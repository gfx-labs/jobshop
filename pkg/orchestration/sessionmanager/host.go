package sessionmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// sessionCwd is where the agent works: the session worktree or pool dir.
func (c *Manager) sessionCwd(t domain.Ticket) string { return c.SessionCwdIn(c.Config(), t) }

// SessionCwdIn is sessionCwd under cfg.
func (c *Manager) SessionCwdIn(cfg *config.Config, t domain.Ticket) string {
	p, ok := cfg.Pools[t.Pool]
	if ok && p.Repo != "" {
		return filepath.Join(c.Root.SessionDir(t.ID), "work")
	}
	if ok {
		return p.Dir
	}
	return c.Root.SessionDir(t.ID)
}

// HostSpec builds the spec a new host for t would get. EnvHash also covers
// the env the host inherits from this controller, so a deploy that changes
// either is noticed when a live host is adopted.
func (c *Manager) HostSpec(t domain.Ticket, f domain.SessionFields) (session.Spec, string, error) {
	agent, ok := c.Config().Agents[f.Agent]
	if !ok {
		return session.Spec{}, "", fmt.Errorf("unknown agent %q", f.Agent)
	}
	exe, err := c.HostExe()
	if err != nil {
		return session.Spec{}, "", err
	}
	return session.BuildSpec(agent, session.Launch{
		ID: t.ID, HostDir: c.Root.SessionDir(t.ID), Socket: c.SocketPath(t.ID),
		Exe: exe, Cwd: c.sessionCwd(t), TraceParent: f.TraceParent,
		SandboxKey: sandbox.Key(c.Config(), t.Pool), IsolationKey: c.IsolationKey(t.Pool),
	}), exe, nil
}

// spawnHost prepares the session directory and starts a detached host.
func (c *Manager) spawnHost(t domain.Ticket, f domain.SessionFields) error {
	spec, exe, err := c.HostSpec(t, f)
	if err != nil {
		return err
	}
	dir := c.Root.SessionDir(t.ID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	worktree, err := c.ensureWorktree(t, spec.Dir)
	if err != nil {
		return err
	}
	home, err := c.sessionMappedHome(t, f)
	if err != nil {
		return err
	}
	if spec.Sandbox, err = sandbox.BuildSandbox(c.Config(), t.Pool, dir, exe, spec.Dir, home); err != nil {
		return err
	}
	if err := c.DNS.Check(c.Config(), t.Pool, spec.Sandbox); err != nil {
		return err
	}
	spec.SetHome(home)
	if err := c.ApplyIsolation(&spec.Spec, t.Pool); err != nil {
		return err
	}
	if err := spec.Restrict(dir, c.Config().IsolationFor(t.Pool).User, f.Slot); err != nil {
		return err
	}
	if home != "" {
		if err := c.checkMappedAccess(spec.Spec, f.Slot, t.Pool); err != nil {
			return err
		}
	}
	if err := spec.Prepare(dir, worktree, c.Options.ShellProbe); err != nil {
		return err
	}
	if c.Options.Hosts != nil {
		if err := c.Options.Hosts.Start(dir); err != nil {
			return err
		}
		c.Log.Info("spawned host", "session", t.ID, "in_process", true, "agent", f.Agent)
		return nil
	}
	d, err := c.StartDetachedHost(t.ID, dir)
	if err != nil {
		return err
	}
	c.Log.Info("spawned host", "session", t.ID, "pid", d.Pid, "agent", f.Agent)
	return nil
}

// HostExe locates the binary shared by sessions and command steps.
func (c *Manager) HostExe() (string, error) {
	if c.Options.HostExe != "" {
		return c.Options.HostExe, nil
	}
	// The host runs the exact build of this controller even if the release
	// symlink moves later.
	return os.Readlink("/proc/self/exe")
}

// ensureWorktree makes the session's worktree of the pool repo. It reports
// whether the pool uses a worktree. A missing repo, or a ref or path git
// rejects, is a permanent error (#146).
func (c *Manager) ensureWorktree(t domain.Ticket, cwd string) (bool, error) {
	repo, ref := c.sessionCheckout(c.Config(), t)
	if repo == "" {
		return false, nil
	}
	return true, c.AddWorktree(repo, ref, cwd, "jobshop session "+t.ID, "pool "+t.Pool)
}

// sessionCheckout is the git checkout and ref session t takes its
// worktree from: the pool's Repos entry for the session's repo key
// (JOB-207), else the pool's repo. "" when the pool has no repo.
func (c *Manager) sessionCheckout(cfg *config.Config, t domain.Ticket) (repo, ref string) {
	p, ok := cfg.Pools[t.Pool]
	if !ok || p.Repo == "" {
		return "", ""
	}
	key := ""
	if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
		key = f.Repo
	}
	return p.Checkout(key)
}

// ClaimNext narrows a pool queue claim to the session's repo key on a
// pool keyed by repo (JOB-207): a keyed session takes only its repo's
// tickets, a default session every other repo's.
func ClaimNext(cfg *config.Config, pool, repo string, req store.ClaimNext) store.ClaimNext {
	p := cfg.Pools[pool]
	if len(p.Repos) == 0 {
		return req
	}
	if key := p.RepoKey(repo); key != "" {
		req.Repo = key
	} else {
		req.RepoNotIn = p.RepoKeys()
	}
	return req
}

// LoadSession reads the ticket and fields at the same revision.
func (c *Manager) LoadSession(ctx context.Context, id string) (domain.Ticket, domain.SessionFields, error) {
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return t, domain.SessionFields{}, err
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	return t, f, err
}

// SessionRepo is a session's pool repo key (SessionFields.Repo), ""
// when it has none or is not a session.
func (c *Manager) SessionRepo(ctx context.Context, id string) string {
	t, f, err := c.LoadSession(ctx, id)
	if err != nil || t.Kind != domain.KindSession {
		return ""
	}
	return f.Repo
}

// AddWorktree serializes git changes with removals and other users of the checkout.
func (c *Manager) AddWorktree(repo, ref, cwd, reason, what string) error {
	c.GitMu.Lock()
	defer c.GitMu.Unlock()
	return session.AddWorktree(c.Log, repo, ref, cwd, reason, what)
}

// RemoveWorktree deletes a session's worktree. caller names the code path
// in the log (#154). The routine removal of a closed session logs at Info;
// the refusal and a failed remove stay Warn. It refuses while the ticket is
// open or the host is alive: a live session's worktree must never go.
func (c *Manager) RemoveWorktree(cfg *config.Config, t domain.Ticket, caller string) {
	repo, _ := c.sessionCheckout(cfg, t)
	if repo == "" {
		return
	}
	cwd := c.SessionCwdIn(cfg, t)
	if _, err := os.Stat(cwd); err != nil {
		return
	}
	if t.Status != domain.StatusClosed || session.HostAlive(c.Root.SessionDir(t.ID)) {
		c.Log.Warn("refusing to remove worktree of live session", "session", t.ID, "caller", caller,
			"status", t.Status, "cwd", cwd)
		return
	}
	c.Log.Info("removing session worktree", "session", t.ID, "caller", caller, "cwd", cwd)
	c.GitMu.Lock()
	defer c.GitMu.Unlock()
	session.RemoveWorktree(c.Log, t.ID, repo, cwd)
}

// Supervise heartbeats live sessions and returns the held set for the scale pass.
// A nil set means the pass must skip scaling.
func (c *Manager) Supervise(ctx context.Context, cfg *config.Config, lease time.Duration, metricsServing bool) map[string]bool {
	// One read of every in-progress ticket serves the heartbeats, the
	// gauges and the scale plan: N sessions cost one query (JOB-197).
	inProgress, listErr := c.Store.List(ctx, store.Filter{Status: domain.StatusInProgress, Limit: store.NoLimit})
	var held map[string]bool
	if listErr == nil {
		held = Holders(inProgress)
		live := c.Super.liveRunners()
		for _, t := range inProgress {
			if _, ok := live[t.Holder]; !ok {
				continue
			}
			cl := store.Claim{TicketID: t.ID, Holder: t.Holder, Fence: t.Fence}
			if _, err := c.Store.Heartbeat(ctx, cl, lease); err != nil && !errors.Is(err, domain.ErrNotHolder) {
				c.Log.WarnContext(ctx, "heartbeat", "ticket", t.ID, "err", err)
			}
		}
	}
	if metricsServing {
		c.recordGauges(ctx, cfg, held)
	}
	// A nil set means the read failed. Scaling then would see every session idle.
	return held
}

// recordGauges sets the session and ready-ticket gauges for each pool.
// Session state is backoff, working (holds a ticket) or idle. held is the
// holders of the in-progress tickets; nil skips the session gauges.
func (c *Manager) recordGauges(ctx context.Context, cfg *config.Config, held map[string]bool) {
	backoff := map[string]bool{}
	for id, r := range c.Super.liveRunners() {
		if !r.backoff().IsZero() {
			backoff[id] = true
		}
	}
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return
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
		c.Metrics.Sessions.Record(ctx, n, metric.WithAttributes(telemetry.AttrPool.String(k[0]), telemetry.AttrState.String(k[1])))
	}
	byPool := map[string][]string{}
	for _, s := range open {
		byPool[s.Pool] = append(byPool[s.Pool], s.ID)
	}
	c.RecordCgroupMetrics(ctx, cfg, byPool)
	c.RecordInboxGauges(ctx, cfg)
	for name, p := range cfg.Pools {
		// Ready is capped by the store's default limit; enough for a gauge.
		if ready, err := c.Store.List(ctx, store.Filter{Project: p.Project, Pool: name, Ready: true}); err == nil {
			c.Metrics.Ready.Record(ctx, int64(len(ready)), metric.WithAttributes(
				telemetry.AttrProject.String(p.Project), telemetry.AttrPool.String(name)))
		}
	}
}

// BackingOffPools returns pools with a session waiting out a rate limit.
func (c *Supervisor) BackingOffPools() map[string]bool {
	out := map[string]bool{}
	for _, r := range c.liveRunners() {
		if !r.backoff().IsZero() {
			out[r.pool] = true
		}
	}
	return out
}

// sessionTrace starts the trace a new session's lifecycle spans and its
// agent's CLI calls join, returning its traceparent. The root span ends at
// once: a span open for the whole session would be lost on restart.
func (c *Manager) sessionTrace(ctx context.Context, project, pool, agent string) string {
	ctx, span := c.Tracer.Start(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), "session",
		trace.WithNewRoot(), trace.WithAttributes(telemetry.AttrProject.String(project),
			telemetry.AttrPool.String(pool), attribute.String("jobshop.agent", agent)))
	defer span.End()
	return telemetry.TraceParent(ctx)
}

// lifecycle records one session lifecycle event (spawn, adopt, restart,
// end) as a span in the session's trace.
func (r *runner) lifecycle(event string, attrs ...attribute.KeyValue) {
	ctx := telemetry.WithTraceParent(r.ctx, r.traceParent)
	_, span := r.c.Tracer.Start(ctx, "session "+event, trace.WithAttributes(append(attrs,
		telemetry.AttrSession.String(r.id), telemetry.AttrPool.String(r.pool),
		telemetry.AttrModel.String(r.conversation.Model), telemetry.AttrEffort.String(r.conversation.Effort))...))
	span.End()
}

// NewSession creates a session ticket, opens its CLI socket and, when its
// agent is configured, starts its driver. Sessions whose agent is not in
// the config are external: something else (a human running an agent with
// JOBSHOP_SOCKET) drives them. repo is the pool repo key (JOB-207), ""
// for the pool's default repo.
func (c *Manager) NewSession(ctx context.Context, cfg *config.Config, actor, project, pool, agent, key, title, displayName, repo string) (domain.Ticket, error) {
	if agent == "" {
		return domain.Ticket{}, fmt.Errorf("%w: agent is required", domain.ErrInvalid)
	}
	// The slot pick and the create are one step, so two creates in the
	// same pool never take the same per-session id (#540).
	c.Super.slotMu.Lock()
	slot, err := c.sessionSlot(ctx, cfg, pool)
	if err != nil {
		c.Super.slotMu.Unlock()
		return domain.Ticket{}, err
	}
	if displayName == "" {
		displayName = cfg.Pools[pool].DisplayName
	}
	fields, err := json.Marshal(domain.SessionFields{Agent: agent, Repo: repo, Key: key, DisplayName: displayName, TraceParent: c.sessionTrace(ctx, project, pool, agent), Slot: slot})
	if err != nil {
		c.Super.slotMu.Unlock()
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
	t, err := store.Create(ctx, c.Store, actor, store.NewTicket{
		Project: project, Kind: domain.KindSession, Title: title, Pool: pool, Fields: fields,
	})

	c.Super.slotMu.Unlock()
	if err != nil {
		return t, err
	}
	if err := c.OpenSession(t); err != nil {
		return t, err
	}
	c.Drive(cfg, t)
	return t, nil
}

// Drive starts the driver for a session whose agent is configured.
func (c *Manager) Drive(cfg *config.Config, t domain.Ticket) {
	if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
		c.StartRunner(cfg, t, f)
	}
}

// client is the ACP client side for this runner's connection. A read-only
// attention chat (#606) reads; it does not edit, run or delete until the
// operator writes.
func (r *runner) client() *session.Client {
	return &session.Client{
		Traffic: &r.traffic,
		TurnEnd: r.turnEnd,
		Refuse: func(kind *acp.ToolKind) bool {
			return r.c.Super.IsReadOnly(r.id) && !conversation.ReadOnlyTool(kind)
		},
	}
}

// Holders collects the sessions holding the given in-progress tickets.
func Holders(ts []domain.Ticket) map[string]bool {
	held := make(map[string]bool, len(ts))
	for _, t := range ts {
		if t.Holder != "" {
			held[t.Holder] = true
		}
	}
	return held
}

// changesPrompt is the ticket prompt section for an open change request.
func changesPrompt(t domain.Ticket) string {
	if t.Kind != domain.KindStep {
		return ""
	}
	f, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil || f.Changes == nil {
		return ""
	}
	ch := f.Changes
	return fmt.Sprintf("# Changes requested\n\nStep %s (%s) reviewed your earlier result and requested changes (review round %d of %d). "+
		"Address every finding below on the same branch or PR, then close this step as usual: %s reviews it again.\n\n%s\n\n",
		ch.Step, ch.Ticket, ch.Round, ch.Max, ch.Step, ch.Findings)
}

// IndexJournal replaces the session's record in the journals collection
// with a summary of its journal. One record per session keeps
// re-indexing after every turn idempotent across controller restarts.
func (c *Manager) IndexJournal(ctx context.Context, id, pool, ticketID string) {
	text, at, ok := journal.Summary(c.Root.SessionDir(id))
	if !ok {
		return
	}
	d := journal.Doc{Session: id, Ticket: ticketID, Project: c.project(ctx, id, pool), At: at, Text: text}
	if err := journal.Index(context.WithoutCancel(ctx), c.Store, d); err != nil {
		c.Log.WarnContext(ctx, "index journal for recall", "err", err)
	}
}
