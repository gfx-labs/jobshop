package control

import (
	"cmp"
	"context"
	"fmt"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketview"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// DefaultEventBuffer is the per-subscriber event buffer.
const DefaultEventBuffer = eventstream.DefaultEventBuffer

func scopeOf(w rpc.Whoami) scope {
	return scope{admin: w.Admin, actor: w.Actor, session: w.Session, project: w.Project, pool: w.Pool}
}

func (sc scope) identity() rpc.Whoami {
	return rpc.Whoami{Actor: sc.actor, Admin: sc.admin, Session: sc.session, Project: sc.project, Pool: sc.pool}
}

func forbidden(format string, args ...any) error {
	return fmt.Errorf("%w: %s", rpc.ErrForbidden, fmt.Sprintf(format, args...))
}

func requireAdminWhoami(sc rpc.Whoami, what string) error {
	if !sc.Admin {
		return forbidden("%s needs the admin socket", what)
	}
	return nil
}

func requireAdmin(sc scope, what string) error {
	return requireAdminWhoami(sc.identity(), what)
}

// Read the live config per call so a reload can revoke a grant immediately.
func (c *Controller) hasGrant(sc scope, method string) bool {
	if sc.admin {
		return true
	}
	p, ok := c.config().Pools[sc.pool]
	return ok && p.Allows(method)
}

func (c *Controller) requireGrant(sc scope, method, what string) error {
	if c.hasGrant(sc, method) {
		return nil
	}
	return forbidden("%s needs the admin socket or pool admin grant %q", what, method)
}

func (c *Controller) requireGrantWhoami(w rpc.Whoami, method, what string) error {
	return c.requireGrant(scopeOf(w), method, what)
}

// project picks the request's project: a session is pinned to its own.
func (c *Controller) project(sc scope, asked string) (string, error) {
	if !sc.admin {
		if asked != "" && asked != sc.project {
			return "", forbidden("session is scoped to project %s", sc.project)
		}
		return sc.project, nil
	}
	if asked == "" {
		asked = c.config().DefaultProject
	}
	if asked == "" {
		return "", fmt.Errorf("%w: no project given and no default_project configured", domain.ErrInvalid)
	}
	if _, ok := c.config().Projects[asked]; !ok {
		return "", fmt.Errorf("%w: unknown project %q", domain.ErrInvalid, asked)
	}
	return asked, nil
}

// clk is the controller's clock; the wall clock for a Controller built
// without Run (internal tests).
func (c *Controller) clk() clock.Clock {
	if c.opt.Clock != nil {
		return c.opt.Clock
	}
	return clock.Real{}
}

func (c *Controller) now() time.Time { return c.clk().Now() }

// after is time.After on the controller's clock.
func (c *Controller) after(d time.Duration) <-chan time.Time { return c.clk().After(d) }

// endSession stops a session's socket, frees everything it held and removes
// its worktree.
func (c *Controller) endSession(ctx context.Context, cfg *config.Config, id, reason string) {
	c.sessions().EndSession(ctx, cfg, id, reason)
}

// sessionInfoOf is sessionInfo given the session's ticket (nil if it has
// none) and the in-progress tickets it holds.
func (c *Controller) sessionInfoOf(id string, sess *domain.Ticket, held []domain.Ticket) rpc.SessionInfo {
	dir := c.root.SessionDir(id)
	info := rpc.LiveSessionInfo(id, sess, held)
	info.Alive, info.HostPid = session.HostAlive(dir), session.HostPid(dir)
	c.super.FillInfo(id, &info)
	if info.ToolTarget != "" || info.ToolIntent != "" {
		// A command line can carry a secret: redact as the journal is.
		red := c.redactor(sessionEnv(dir))
		info.ToolTarget, info.ToolIntent = red.Text(info.ToolTarget), red.Text(info.ToolIntent)
	}
	if !info.Alive {
		info.AgentPid = 0
		if ex, ok := host.ReadExit(dir); ok {
			info.Exit = ex.Reason
		}
	}
	if seq, at := host.JournalTail(dir); seq > 0 {
		info.Seq, info.SeqTime = seq, &at
	}
	return info
}

// sessionBusy reports whether the controller runs a turn on the session now.
func (c *Controller) sessionBusy(id string) bool {
	return c.super.Busy(id)
}

func (c *Controller) whoami(_ context.Context, sc scope, _ struct{}) (any, error) {
	return sc.identity(), nil
}

// version is open to every caller: post-merge sessions check the deploy
// with it.
func (c *Controller) version(_ context.Context, _ scope, _ struct{}) (any, error) {
	return rpc.VersionResult{Version: c.opt.Version, Commit: c.opt.Commit}, nil
}

func (c *Controller) deskConfig(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "desk config"); err != nil {
		return nil, err
	}
	return c.config().Desk, nil
}

func (c *Controller) shutdown(_ context.Context, sc scope, p rpc.ShutdownParams) (any, error) {
	if err := requireAdmin(sc, "shutdown"); err != nil {
		return nil, err
	}
	if p.All {
		// Ending sessions takes a while; the caller waits for the socket to
		// close rather than for this response.
		go c.stopAll()
		return struct{}{}, nil
	}
	// Let the response flush before sockets close.
	time.AfterFunc(50*time.Millisecond, c.cancel)
	return struct{}{}, nil
}

// finishTick publishes the last completed pass to system status subscribers.
func (c *Controller) finishTick(start time.Time) {
	status, first := c.ticks.Finish(c.now(), start)
	if first != nil {
		c.log.Info("first ticks", first...)
	}
	if c.events != nil {
		c.events.Publish([]rpc.Event{{Kind: rpc.EventKindSystem, System: &status, Time: status.LastTick}})
	}
}

// systemStatus answers any caller, admin socket or session of any project
// (#1292). rpc.SystemStatus holds only timings, counts and the names of
// the fixed tick steps: no paths, tickets or tokens. A field that carries
// anything else must be left out for a caller without the pool-list grant.
func (c *Controller) systemStatus(_ context.Context, _ scope, _ struct{}) (any, error) {
	return c.ticks.Snapshot(), nil
}

// eventsSubscribe streams change events as events.event notifications
// until the caller hangs up, the controller stops or the caller lags.
func (c *Controller) eventsSubscribe(ctx context.Context, sc scope, p rpc.EventsSubscribeParams) (any, error) {
	if err := requireAdmin(sc, "events subscribe"); err != nil {
		return nil, err
	}
	if sc.peer == nil || sc.peer.conn == nil {
		return nil, fmt.Errorf("%w: subscribe needs a socket connection", domain.ErrInvalid)
	}
	emit := func(ev rpc.Event) error { return sc.peer.conn.SendNotification(ctx, rpc.NotifyEvent, ev) }
	return c.events.Subscribe(ctx, c.store, p, emit)
}

func (c *Controller) views() *ticketview.View {
	return &ticketview.View{Store: c.store, Config: c.config, Now: c.now, Busy: c.sessionBusy, Current: c.currentWhoami, Log: c.log}
}

func (c *Controller) ticketGraph(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.views().Graph(ctx, sc.identity(), p)
}

func (c *Controller) ticketTimeline(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.views().Timeline(ctx, sc.identity(), p)
}

func (c *Controller) ticketTrace(ctx context.Context, sc scope, p rpc.TraceParams) (any, error) {
	return c.views().Trace(ctx, sc.identity(), p)
}

func (c *Controller) runLinks(ctx context.Context, run domain.Ticket, steps []domain.Ticket) ([]string, string, error) {
	return c.views().RunLinks(ctx, run, steps)
}

func (c *Controller) upsert(ctx context.Context, sc scope, p rpc.UpsertParams) (any, error) {
	if err := requireAdmin(sc, "ticket upsert"); err != nil {
		return nil, err
	}
	if p.Key == "" {
		return nil, fmt.Errorf("%w: upsert needs a key", domain.ErrInvalid)
	}
	project, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	p.Project = project
	return c.tickets().Upsert(ctx, sc.actor, p, func(ctx context.Context, p rpc.CloseParams) (domain.Ticket, error) {
		v, err := c.closeTicket(ctx, sc, p)
		if err != nil {
			return domain.Ticket{}, err
		}
		return v.(domain.Ticket), nil
	})
}

func (c *Controller) orphaned(ctx context.Context, cfg *config.Config, project string, limit int) ([]domain.Ticket, error) {
	return c.tickets().Orphaned(ctx, cfg, project, limit)
}

func (c *Controller) writeKeyClaim(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	return c.tickets().WriteKeyClaim(ctx, sc.project, sc.actor, p)
}

func (c *Controller) writeKeyFinish(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	return c.tickets().WriteKeyFinish(ctx, sc.project, p)
}

func (c *Controller) secretScan(_ context.Context, _ scope, p rpc.SecretScanParams) (any, error) {
	return c.tickets().SecretScan(p), nil
}

func (c *Controller) redactWhoami(w rpc.Whoami, what, target string, texts ...*string) {
	c.tickets().RedactWrite(cmp.Or(w.Session, w.Actor), what, target, texts...)
}

func (c *Controller) redactWrite(sc scope, what, target string, texts ...*string) {
	c.redactWhoami(sc.identity(), what, target, texts...)
}

func (c *Controller) reportIncidents(ctx context.Context, sc scope, p rpc.IncidentsParams) (any, error) {
	if err := c.requireGrant(sc, "report-incidents", "report incidents"); err != nil {
		return nil, err
	}
	return c.incidents.Report(ctx, c.store, c.now(), p.Since, resolutionCrashed, resolutionStuck)
}
