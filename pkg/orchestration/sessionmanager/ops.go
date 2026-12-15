package sessionmanager

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// resolutionClosed: ended on request by `session close` or Desk (JOB-111).
const resolutionClosed = "closed"

// Close ends a session now and frees its slot (JOB-111). The
// runner and host stop first (a running turn is cancelled), so nothing is
// claimed after the held list is read. Claimed tickets are handed back to
// their pool, or to p.Handoff, which reopens them without counting a step
// failure; EndSession then unassigns anything left. The session ticket,
// journal and worktree history stay as for any ended session.
func (c *Manager) Close(ctx context.Context, actor string, p rpc.SessionCloseParams) (any, error) {
	cfg := c.Config()
	if p.Handoff != "" {
		if _, ok := cfg.Pools[p.Handoff]; !ok {
			return nil, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Handoff)
		}
	}
	if p.DryRun {
		held, err := c.heldBy(ctx, p.ID, p.Handoff)
		if err != nil {
			return nil, err
		}
		return rpc.SessionCloseResult{ID: p.ID, DryRun: true, Held: held}, nil
	}

	c.Log.InfoContext(ctx, "session close requested", "session", p.ID, "by", actor)
	c.StopRunner(p.ID)
	held, err := c.heldBy(ctx, p.ID, p.Handoff)
	if err != nil {
		return nil, err
	}
	why := cmp.Or(strings.TrimSpace(p.Reason), "no reason given")
	for _, h := range held {
		// Pre-assigned tickets were never started: EndSession unassigns
		// them. A claimed one with no pool to go back to is released there
		// too, which counts a failed attempt for a step.
		if h.Pool == "" || (h.Status != domain.StatusInProgress && p.Handoff == "") {
			continue
		}
		note := fmt.Sprintf("Session %s was closed by %s (%s); handed back to pool %s.", p.ID, actor, why, h.Pool)
		rt, err := c.Store.Release(ctx, actor, h.ID, nil, store.Outcome{Pool: h.Pool, Note: note})
		if err != nil {
			c.Log.WarnContext(ctx, "session close: hand back", "session", p.ID, "ticket", h.ID, "err", err)
			continue
		}
		c.StepEvent(ctx, cfg, rt)
	}
	closed, err := c.Store.Close(ctx, actor, p.ID, nil, resolutionClosed)
	if err != nil {
		return nil, err
	}
	c.CountClose(ctx, closed)
	c.Metrics.SessionsEnded.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(closed.Pool),
		telemetry.AttrResolution.String(resolutionClosed)))
	_, _ = c.Store.AddComment(ctx, "controller", p.ID, fmt.Sprintf("Session closed by %s: %s", actor, why))
	c.EndSession(ctx, cfg, p.ID, "session closed by "+actor)
	return rpc.SessionCloseResult{ID: p.ID, Held: held, Session: &closed}, nil
}

// heldBy lists what session id holds, claimed or pre-assigned, with the
// pool each would go to: handoff when set, else its own.
func (c *Manager) heldBy(ctx context.Context, id, handoff string) ([]rpc.HeldTicket, error) {
	ts, err := c.Store.List(ctx, store.Filter{Holder: id, Statuses: []domain.Status{domain.StatusInProgress, domain.StatusOpen}})
	if err != nil {
		return nil, err
	}
	out := make([]rpc.HeldTicket, 0, len(ts))
	for _, t := range ts {
		out = append(out, rpc.HeldTicket{ID: t.ID, Title: t.Title, Kind: t.Kind, Status: t.Status, Pool: cmp.Or(handoff, t.Pool)})
	}
	return out, nil
}

func (r *runner) applyConfig(ctx context.Context, conn *acp.ClientSideConnection) error {
	_, f, err := r.c.LoadSession(ctx, r.id)
	if err != nil {
		return err
	}
	want := r.c.Config().SessionOptions(r.pool, f.Agent)
	return r.conversation.ApplyConfig(ctx, conn, r.acpID(), f, want, func(id, old, v string) {
		r.lifecycle("config", attribute.String("jobshop.config.option", id),
			attribute.String("jobshop.config.old", old), attribute.String("jobshop.config.new", v))
		r.c.Publish([]rpc.Event{{
			Kind: rpc.EventKindSession, Op: rpc.OpSessionConfig, ID: r.id, Pool: r.pool,
			Option: id, Old: old, New: v, Time: r.c.Clock.Now(),
		}})
	})
}

// UpdateSessionFields applies fn to a session's fields with a revision
// check, retrying on a concurrent change.
func (c *Manager) UpdateSessionFields(ctx context.Context, id string, fn func(*domain.SessionFields)) error {
	return c.editSession(ctx, context.WithoutCancel(ctx), "controller", id, fn)
}

// Configure sets overrides for the next turn and wakes an idle runner.
func (c *Manager) Configure(ctx context.Context, actor string, p rpc.SessionConfigParams) error {
	if !p.Reset && len(p.Options) == 0 {
		return fmt.Errorf("%w: give options (model=<value>) or reset", domain.ErrInvalid)
	}
	opts := map[string]string{}
	for k, v := range p.Options {
		if k == "" || v == "" {
			return fmt.Errorf("%w: option %q=%q: id and value are required", domain.ErrInvalid, k, v)
		}
		if k == "effort" {
			k = config.OptionEffort
		}
		opts[k] = v
	}
	err := c.UpdateSessionFields(ctx, p.ID, func(f *domain.SessionFields) {
		if p.Reset {
			// Back to the pool's values: clear what was set so applyConfig
			// sets the pool's value again.
			for k := range f.Override {
				delete(f.Options, k)
			}
			f.Override = nil
		}
		if len(opts) > 0 {
			if f.Override == nil {
				f.Override = map[string]string{}
			}
			maps.Copy(f.Override, opts)
		}
	})
	if err != nil {
		return err
	}
	c.Log.InfoContext(ctx, "session config override", "session", p.ID, "options", opts, "reset", p.Reset, "by", actor)
	c.Super.WakeRunner(p.ID)
	return nil
}

// PruneSessions removes the runtime files, sockets, scratch and worktree
// of closed sessions whose host is dead and which closed more than
// sessions.prune_after ago (#1324). It runs after ScanSessions.
func (c *Manager) PruneSessions(ctx context.Context, cfg *config.Config) {
	after := cfg.Sessions.PruneAfterDuration()
	if after <= 0 {
		return
	}
	cutoff := c.Clock.Now().Add(-after)
	c.SessionScanner().Prune(ctx, cutoff, func(t domain.Ticket) {
		c.RemoveWorktree(cfg, t, "session prune")
	})
}

// SetDisplayName writes the name with a revision check, so a concurrent
// fields write by the runner is not lost.
func (c *Manager) SetDisplayName(ctx context.Context, actor, id, name string) error {
	return c.editSession(ctx, ctx, actor, id, func(f *domain.SessionFields) { f.DisplayName = name })
}

// Session list state (JOB-32). session.list used to walk every session
// directory and read the exit file and journal tail of every closed
// session on each request. A closed session's host state no longer
// changes, so it is saved on the ticket when the session ends, and the
// directory walk for orphaned hosts runs once per housekeeping pass.
// Liveness of open sessions is still read at request time: a stored
// value goes stale on a host crash or controller restart.

// SessionScanner shares cached orphan and prune state with all requests.
func (c *Manager) SessionScanner() sessionrun.Scanner {
	return sessionrun.Scanner{
		State: &c.Super.scan, Store: c.Store, Log: c.Log,
		Dir: c.Root.SessionDir, HostAlive: c.HostAlive, Now: c.Clock.Now,
	}
}

// saveEnded stores the host state of a session that just ended.
func (c *Manager) saveEnded(ctx context.Context, id string) {
	e := sessionrun.HostEnded(c.Root.SessionDir(id))
	if err := c.UpdateSessionFields(ctx, id, func(f *domain.SessionFields) { f.Ended = &e }); err != nil {
		c.Log.WarnContext(ctx, "save ended session state", "session", id, "err", err)
	}
}

// ScanSessions walks the session directories: it keeps the ids with a live
// host and no open session ticket, and fills Ended on closed sessions that
// ended before it was recorded. It is a housekeeping step, not a tick
// step (JOB-221): it does file I/O for every session directory ever made
// (thousands) and, until Ended is filled, reads the journal tail of closed
// sessions, which can decompress a whole journal. Under tickMu it held the
// pass for up to 31s while the host was under CPU pressure. A scan at or
// over the slow tick threshold logs "slow scan_sessions" with the
// substep times.
func (c *Manager) ScanSessions(ctx context.Context, threshold time.Duration, hook func(string)) {
	c.SessionScanner().Scan(ctx, threshold, hook, c.saveEnded)
}

// editSession retries from fresh fields. Only background saves detach writes from cancellation.
func (c *Manager) editSession(ctx, writeCtx context.Context, actor, id string, fn func(*domain.SessionFields)) error {
	for range 5 {
		t, f, err := c.LoadSession(ctx, id)
		if err != nil {
			return err
		}
		fn(&f)
		b, err := json.Marshal(f)
		if err != nil {
			return err
		}
		_, err = c.Store.Update(writeCtx, actor, id, store.Update{Fields: b, IfRevision: t.Revision})
		if !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: session %s kept changing", domain.ErrConflict, id)
}

// SetCordon writes a session's cordon (nil lifts it) with a revision check,
// so a concurrent fields write by the runner is not lost.
func (c *Manager) SetCordon(ctx context.Context, actor, id string, cd *domain.Cordon) error {
	err := c.editSession(ctx, ctx, actor, id, func(f *domain.SessionFields) { f.Cordoned = cd })
	if err == nil {
		c.Super.WakeRunner(id)
	}
	return err
}

// SessionCordon reads a session's cordon from the store; nil when in
// rotation or unreadable.
func (c *Manager) SessionCordon(ctx context.Context, id string) *domain.Cordon {
	_, f, err := c.LoadSession(ctx, id)
	if err != nil {
		return nil
	}
	return f.Cordoned
}

// cordonedWork is what a cordoned session may still take: its in-progress
// ticket, then a ticket pre-assigned to it (only with --force). Zero id
// means nothing.
func (c *Manager) cordonedWork(ctx context.Context, id string) string {
	for _, st := range []domain.Status{domain.StatusInProgress, domain.StatusOpen} {
		held, err := c.Store.List(ctx, store.Filter{Holder: id, Status: st, Limit: 1})
		if err == nil && len(held) > 0 {
			return held[0].ID
		}
	}
	return ""
}

// Tickets is the controller store surface used by session lifetimes and turns.
type Tickets interface {
	sessionrun.ScanReader
	journal.Store
	Update(context.Context, string, string, store.Update) (domain.Ticket, error)
	Claim(context.Context, string, string, time.Duration) (domain.Ticket, store.Claim, error)
	ClaimNext(context.Context, store.ClaimNext) (domain.Ticket, store.Claim, error)
	Heartbeat(context.Context, store.Claim, time.Duration) (store.Claim, error)
	Release(context.Context, string, string, *store.Claim, store.Outcome) (domain.Ticket, error)
	Expire(context.Context, string, string, string) ([]string, error)
	Record(context.Context, string, string, string, any) error
	Create(context.Context, string, store.NewTicket) (domain.Ticket, error)
	Close(context.Context, string, string, *store.Claim, string) (domain.Ticket, error)
	AddComment(context.Context, string, string, string) (domain.Comment, error)
	Comments(context.Context, string) ([]domain.Comment, error)
	History(context.Context, string) ([]store.HistoryEntry, error)
}

// BindStore binds store package helpers without handing runners the backend's
// lifecycle, resource configuration or other administration methods.
func BindStore(s store.Store) Tickets { return tickets{s} }

type tickets struct{ store.Store }

func (s tickets) Create(ctx context.Context, actor string, nt store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, s.Store, actor, nt)
}

func (s tickets) Close(ctx context.Context, actor, id string, cl *store.Claim, resolution string) (domain.Ticket, error) {
	return store.Close(ctx, s.Store, actor, id, cl, resolution)
}

func (s tickets) AddComment(ctx context.Context, actor, id, body string) (domain.Comment, error) {
	return store.AddComment(ctx, s.Store, actor, id, body)
}

func (s tickets) Comments(ctx context.Context, id string) ([]domain.Comment, error) {
	return store.Comments(ctx, s.Store, id)
}

func (s tickets) History(ctx context.Context, id string) ([]store.HistoryEntry, error) {
	return store.History(ctx, s.Store, id)
}
