package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	// resolutionCrashed is the resolution of a failed spawn or exhausted restart budget.
	resolutionCrashed = "crashed"
	// resolutionStuck ends a session whose turns keep leaving tickets unclosed.
	resolutionStuck = "stuck"
	// resolutionClosed: ended on request by `session close` or Desk (JOB-111).
	resolutionClosed = "closed"
)

// sessionSupervisor owns session registration independently of pool scheduling.
// Its zero value is ready for use.
type sessionSupervisor struct {
	slotMu sync.Mutex // choosing a per-session id and creating its ticket are one step
	scan   scanState

	mu      sync.Mutex
	runners map[string]*runner
	// readOnly are sessions limited to read methods until a human
	// writes (#606); mirrors SessionFields.ReadOnly.
	readOnly map[string]bool
	// watchers counts Desk streams per session: a watched question chat
	// stays open (JOB-52).
	watchers map[string]int
}

func (s *sessionSupervisor) lookup(id string) *runner {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runners[id]
}

// setReadOnly records a session's read-only state for the socket gate.
func (s *sessionSupervisor) setReadOnly(id string, on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if on {
		if s.readOnly == nil {
			s.readOnly = map[string]bool{}
		}
		s.readOnly[id] = true
	} else {
		delete(s.readOnly, id)
	}
}

// isReadOnly reports whether the socket and ACP tool gates restrict this session.
func (s *sessionSupervisor) isReadOnly(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readOnly[id]
}

// watch counts a Desk client streaming session id; the returned func ends it.
func (s *sessionSupervisor) watch(id string) func() {
	s.mu.Lock()
	if s.watchers == nil {
		s.watchers = map[string]int{}
	}
	s.watchers[id]++
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.watchers[id]--; s.watchers[id] <= 0 {
			delete(s.watchers, id)
		}
	}
}

// watched reports whether a Desk stream keeps the session open.
func (s *sessionSupervisor) watched(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watchers[id] > 0
}

// liveRunners snapshots the drivers before checking backoffs or heartbeating claims.
func (s *sessionSupervisor) liveRunners() map[string]*runner {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.runners)
}

// wakeRunner ends a runner's idle wait so it sees a cordon change, or a
// new message (#603), now instead of at its next poll.
func (s *sessionSupervisor) wakeRunner(id string) {
	if r := s.lookup(id); r != nil {
		notify(r.restartWake)
	}
}

func (s *sessionSupervisor) requireRunner(id string) (*runner, error) {
	r := s.lookup(id)
	if r == nil {
		return nil, fmt.Errorf("%w: session %s has no controller-driven host", domain.ErrInvalid, id)
	}
	return r, nil
}

// pool identifies which queue to wake for a direct message or assignment.
func (s *sessionSupervisor) pool(id string) (string, bool) {
	r := s.lookup(id)
	if r == nil {
		return "", false
	}
	return r.pool, true
}

// busy reports an active turn, including any unclosed-ticket reminder.
func (s *sessionSupervisor) busy(id string) bool {
	r := s.lookup(id)
	return r != nil && r.turning.Load()
}

// restartRequest checks the runner before the controller logs and requests a restart.
func (s *sessionSupervisor) restartRequest(id string) (func(bool), error) {
	r, err := s.requireRunner(id)
	if err != nil {
		return nil, err
	}
	return r.requestRestart, nil
}

// cancel interrupts only the current turn and reports whether one was running.
func (s *sessionSupervisor) cancel(id string) (bool, error) {
	r, err := s.requireRunner(id)
	if err != nil {
		return false, err
	}
	if !r.inTurn.Load() {
		return false, nil
	}
	notify(r.cancelNow)
	return true, nil
}

// fillInfo snapshots the runner without exposing its locks or channels.
func (s *sessionSupervisor) fillInfo(id string, info *rpc.SessionInfo) {
	r := s.lookup(id)
	if r == nil {
		return
	}
	r.mu.Lock()
	info.AgentPid = r.agentPid
	if !r.backoffUntil.IsZero() {
		bu := r.backoffUntil
		info.BackoffUntil = &bu
	}
	r.mu.Unlock()
	info.Crashes = r.crashCount()
	if r.inTurn.Load() || r.turning.Load() {
		// turning also covers the unclosed reminder, a turn inTurn
		// does not (JOB-184): the timeline reads the same flag.
		info.Busy = true
		t := r.traffic.Running()
		info.Tool, info.ToolTarget, info.ToolIntent = t.Title, t.Target, t.Intent
	}
	info.Drained = r.c.sched.Drained(r.pool)
}

// backingOffPools returns pools with a session waiting out a rate limit.
func (s *sessionSupervisor) backingOffPools() map[string]bool {
	out := map[string]bool{}
	for _, r := range s.liveRunners() {
		if !r.backoff().IsZero() {
			out[r.pool] = true
		}
	}
	return out
}

// supervise heartbeats live sessions, records gauges, and reconciles pools.
func (c *Controller) supervise(ctx context.Context, cfg *config.Config, lease time.Duration) {
	// One read of every in-progress ticket serves the heartbeats, the
	// gauges and the scale plan: N sessions cost one query (JOB-197).
	inProgress, listErr := c.store.List(ctx, store.Filter{Status: domain.StatusInProgress, Limit: store.NoLimit})
	var held map[string]bool
	if listErr == nil {
		held = holders(inProgress)
		live := c.super.liveRunners()
		for _, t := range inProgress {
			if _, ok := live[t.Holder]; !ok {
				continue
			}
			cl := store.Claim{TicketID: t.ID, Holder: t.Holder, Fence: t.Fence}
			if _, err := c.store.Heartbeat(ctx, cl, lease); err != nil && !errors.Is(err, domain.ErrNotHolder) {
				c.log.WarnContext(ctx, "heartbeat", "ticket", t.ID, "err", err)
			}
		}
	}
	// A nil set means the read failed. Scaling then would see every session idle.
	scale := !c.draining.Load() && held != nil
	if !scale && !c.metricsServing {
		return
	}
	// One list of the open sessions serves the gauges and every pool's
	// scale plan, not one per pool (#1523). It is read after the
	// in-progress set, as each used to be.
	open, err := c.openSessions(ctx)
	if err != nil {
		return
	}
	if c.metricsServing {
		c.recordGauges(ctx, cfg, held, open)
	}
	if scale {
		c.reconcile(ctx, cfg, held, open)
	}
}

// holders collects the sessions holding the given in-progress tickets.
func holders(ts []domain.Ticket) map[string]bool {
	held := make(map[string]bool, len(ts))
	for _, t := range ts {
		if t.Holder != "" {
			held[t.Holder] = true
		}
	}
	return held
}

// recordGauges sets the session and ready-ticket gauges for each pool.
// Session state is backoff, working (holds a ticket) or idle. held is the
// holders of the in-progress tickets; nil skips the session gauges. open is
// the open sessions.
func (c *Controller) recordGauges(ctx context.Context, cfg *config.Config, held map[string]bool, open []domain.Ticket) {
	backoff := map[string]bool{}
	for id, r := range c.super.liveRunners() {
		if !r.backoff().IsZero() {
			backoff[id] = true
		}
	}
	counts := map[[2]string]int64{}
	for name := range cfg.Pools {
		for _, st := range []string{"idle", "working", "backoff"} {
			counts[[2]string{name, st}] = 0
		}
	}
	for _, s := range open {
		state := "idle"
		if backoff[s.ID] {
			state = "backoff"
		} else if held[s.ID] {
			state = "working"
		}
		counts[[2]string{s.Pool, state}]++
	}
	for k, n := range counts {
		if held == nil {
			break // the in-progress read failed: no state to report
		}
		c.metrics.Sessions.Record(ctx, n, metric.WithAttributes(telemetry.AttrPool.String(k[0]), telemetry.AttrState.String(k[1])))
	}
	byPool := map[string][]string{}
	for _, s := range open {
		byPool[s.Pool] = append(byPool[s.Pool], s.ID)
	}
	c.recordCgroupMetrics(ctx, cfg, byPool)
	c.recordInboxGauges(ctx, cfg)
	for name, p := range cfg.Pools {
		// Ready is capped by the store's default limit; enough for a gauge.
		if ready, err := c.store.List(ctx, store.Filter{Project: p.Project, Pool: name, Ready: true}); err == nil {
			c.metrics.Ready.Record(ctx, int64(len(ready)), metric.WithAttributes(
				telemetry.AttrProject.String(p.Project), telemetry.AttrPool.String(name)))
		}
	}
}

// stopAll is the full shutdown: end every session, then stop.
func (c *Controller) stopAll() {
	c.draining.Store(true)
	ctx := context.WithoutCancel(c.ctx)
	cfg := c.config()
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		c.log.Error("shutdown: list sessions", "err", err)
	}
	var wg sync.WaitGroup
	for _, t := range open {
		wg.Go(func() {
			c.stopRunner(t.ID)
			if t2, err := store.Close(ctx, c.store, "controller", t.ID, nil, "shutdown"); err != nil {
				c.log.Error("shutdown: close session", "session", t.ID, "err", err)
			} else {
				c.countClose(ctx, t2)
			}
			c.endSession(ctx, cfg, t.ID, "controller shutdown")
		})
	}
	wg.Wait()
	c.log.Info("all sessions stopped", "count", len(open))
	c.cancel()
}

// endSession stops a session's socket, frees everything it held and removes
// its worktree.
func (c *Controller) endSession(ctx context.Context, cfg *config.Config, id, reason string) {
	c.closeSession(id)
	c.super.setReadOnly(id, false)
	// Every caller stopped the host first, so exit.json is written.
	c.saveEnded(ctx, id)
	if t, err := c.store.Get(ctx, id); err == nil {
		c.removeWorktree(cfg, t, "endSession: "+reason)
		c.removeSlotHome(cfg, t)
	}
	released, err := c.store.Expire(ctx, "controller", id, reason)
	if err != nil {
		c.log.ErrorContext(ctx, "release session claims", "session", id, "err", err)
		return
	}
	c.stepEvents(ctx, cfg, released)
	if len(released) > 0 {
		c.log.InfoContext(ctx, "released session claims", "session", id, "tickets", released)
	}
}

// sessionTrace starts the trace a new session's lifecycle spans and its
// agent's CLI calls join, returning its traceparent. The root span ends at
// once: a span open for the whole session would be lost on restart.
func (c *Controller) sessionTrace(ctx context.Context, project, pool, agent string) string {
	ctx, span := c.rootSpan(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), "session",
		telemetry.AttrProject.String(project),
		telemetry.AttrPool.String(pool), attribute.String("jobshop.agent", agent))
	defer span.End()
	return telemetry.TraceParent(ctx)
}

// newSession creates a session ticket, opens its CLI socket and, when its
// agent is configured, starts its driver. Sessions whose agent is not in
// the config are external: something else (a human running an agent with
// JOBSHOP_SOCKET) drives them. repo is the pool repo key (JOB-207), ""
// for the pool's default repo.
func (c *Controller) newSession(ctx context.Context, cfg *config.Config, actor, project, pool, agent, key, title, displayName, repo string) (domain.Ticket, error) {
	if agent == "" {
		return domain.Ticket{}, fmt.Errorf("%w: agent is required", domain.ErrInvalid)
	}
	// The slot pick and the create are one step, so two creates in the
	// same pool never take the same per-session id (#540).
	c.super.slotMu.Lock()
	slot, err := c.sessionSlot(ctx, cfg, pool)
	if err != nil {
		c.super.slotMu.Unlock()
		return domain.Ticket{}, err
	}
	if displayName == "" {
		displayName = cfg.Pools[pool].DisplayName
	}
	fields, err := json.Marshal(domain.SessionFields{Agent: agent, Repo: repo, Key: key, DisplayName: displayName, TraceParent: c.sessionTrace(ctx, project, pool, agent), Slot: slot})
	if err != nil {
		c.super.slotMu.Unlock()
		return domain.Ticket{}, err
	}
	if title == "" {
		title = agent + " session"
		if pool != "" {
			title = pool + " " + title
		}
		if repo != "" {
			title += " for " + repo
		}
	}
	t, err := store.Create(ctx, c.store, actor, store.NewTicket{
		Project: project, Kind: domain.KindSession, Title: title, Pool: pool, Fields: fields,
	})
	c.super.slotMu.Unlock()
	if err != nil {
		return t, err
	}
	if err := c.openSession(t); err != nil {
		return t, err
	}
	c.drive(cfg, t)
	return t, nil
}

// drive starts the driver for a session whose agent is configured.
func (c *Controller) drive(cfg *config.Config, t domain.Ticket) {
	if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
		c.startRunner(cfg, t, f)
	}
}

// loadSession reads the ticket and fields at the same revision.
func (c *Controller) loadSession(ctx context.Context, id string) (domain.Ticket, domain.SessionFields, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return t, domain.SessionFields{}, err
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	return t, f, err
}

// sessionRepo is a session's pool repo key (SessionFields.Repo), ""
// when it has none or is not a session.
func (c *Controller) sessionRepo(ctx context.Context, id string) string {
	t, f, err := c.loadSession(ctx, id)
	if err != nil || t.Kind != domain.KindSession {
		return ""
	}
	return f.Repo
}

// updateSessionFields applies fn to a session's fields with a revision
// check, retrying on a concurrent change.
func (c *Controller) updateSessionFields(ctx context.Context, id string, fn func(*domain.SessionFields)) error {
	return c.editSession(context.WithoutCancel(ctx), "controller", id, fn)
}

func (c *Controller) editSession(ctx context.Context, actor, id string, fn func(*domain.SessionFields)) error {
	_, err := store.EditFields(ctx, c.store, actor, id, func(_ domain.Ticket, f *domain.SessionFields) (bool, error) {
		fn(f)
		return true, nil
	})
	return err
}

// setDisplayName writes the name with a revision check, so a concurrent
// fields write by the runner is not lost.
func (c *Controller) setDisplayName(ctx context.Context, actor, id, name string) error {
	return c.editSession(ctx, actor, id, func(f *domain.SessionFields) { f.DisplayName = name })
}

// setCordon writes a session's cordon (nil lifts it) with a revision check,
// so a concurrent fields write by the runner is not lost.
func (c *Controller) setCordon(ctx context.Context, actor, id string, cd *domain.Cordon) error {
	err := c.editSession(ctx, actor, id, func(f *domain.SessionFields) { f.Cordoned = cd })
	if err == nil {
		c.super.wakeRunner(id)
	}
	return err
}

// sessionCordon reads a session's cordon from the store; nil when in
// rotation or unreadable.
func (c *Controller) sessionCordon(ctx context.Context, id string) *domain.Cordon {
	_, f, err := c.loadSession(ctx, id)
	if err != nil {
		return nil
	}
	return f.Cordoned
}

// cordonedWork is what a cordoned session may still take: its in-progress
// ticket, then a ticket pre-assigned to it (only with --force). Zero id
// means nothing.
func (c *Controller) cordonedWork(ctx context.Context, id string) string {
	for _, st := range []domain.Status{domain.StatusInProgress, domain.StatusOpen} {
		held, err := c.store.List(ctx, store.Filter{Holder: id, Status: st, Limit: 1})
		if err == nil && len(held) > 0 {
			return held[0].ID
		}
	}
	return ""
}

// heldBy lists what session id holds, claimed or pre-assigned, with the
// pool each would go to: handoff when set, else its own.
func (c *Controller) heldBy(ctx context.Context, id, handoff string) ([]rpc.HeldTicket, error) {
	ts, err := c.store.List(ctx, store.Filter{Holder: id, Statuses: []domain.Status{domain.StatusInProgress, domain.StatusOpen}})
	if err != nil {
		return nil, err
	}
	out := make([]rpc.HeldTicket, 0, len(ts))
	for _, t := range ts {
		out = append(out, rpc.HeldTicket{ID: t.ID, Title: t.Title, Kind: t.Kind, Status: t.Status, Pool: cmp.Or(handoff, t.Pool)})
	}
	return out, nil
}

func (c *Controller) sessionProject(ctx context.Context, id, pool string) string {
	if p, ok := c.config().Pools[pool]; ok {
		return p.Project
	}
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return c.config().DefaultProject
	}
	return t.Project
}

// indexJournal replaces the session's record in the journals collection
// with a summary of its journal. One record per session keeps
// re-indexing after every turn idempotent across controller restarts.
func (c *Controller) indexJournal(ctx context.Context, id, pool, ticketID string) {
	text, at, ok := journal.Summary(c.root.SessionDir(id))
	if !ok {
		return
	}
	d := journal.Doc{Session: id, Ticket: ticketID, Project: c.sessionProject(ctx, id, pool), At: at, Text: text}
	if err := journal.Index(context.WithoutCancel(ctx), c.store, d); err != nil {
		c.log.WarnContext(ctx, "index journal for recall", "err", err)
	}
}
