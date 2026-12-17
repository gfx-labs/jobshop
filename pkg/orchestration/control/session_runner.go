package control

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/logctx"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

const (
	defaultIdle          = 5 * time.Minute
	defaultChatIdle      = time.Hour
	defaultTurn          = 2 * time.Hour
	resolutionIdle       = "idle"
	resolutionDrained    = "drained"
	resolutionScaledDown = "scaled_down"
	resolutionOOM        = "oom"
	// resolutionConfigFailed ends a session whose agent refused a configured
	// option (#304): a turn on the wrong model must not run silently.
	resolutionConfigFailed = "config_failed"
)

// sessionEnd closes a session instead of retrying the host connection.
type sessionEnd struct {
	resolution, reason string
	// permanent marks a spawn error that will repeat (host.Permanent).
	permanent bool
}

func (e sessionEnd) Error() string { return "session ended: " + e.resolution }

// One goroutine drives a runner. A controller restart builds another for
// each open session, restoring the stored fields below (JOB-196).
type runner struct {
	// Fixed at startup from the controller and session ticket.
	c                  *Controller
	id, pool, dir      string
	agent, projectName string
	repo, traceParent  string
	log                *slog.Logger
	ctx                context.Context
	cancel             context.CancelFunc
	done               chan struct{}

	// Shared with RPCs, the supervisor and turn cancellation. Only the
	// runner writes prompt state, so its own reads need no lock.
	mu             sync.Mutex
	stopping       bool
	restartPending bool              // reset: the operator can ask again
	crashes        []time.Time       // reset: a controller restart is not a host crash
	agentPid       int               // from the host welcome
	acpSession     string            // stored; replacement can race a cancel
	backoffUntil   time.Time         // stored; wait before the first claim or prompt
	systemDue      bool              // stored until the first turn on a new host
	injected       map[string]string // stored rule hashes for this conversation
	delivered      time.Time         // stored; only the first chat message takes the pool prompt

	// Signals reset on restart. A busy adopted host still sends turn_end.
	turnEnd     chan struct{}
	restartWake chan struct{}   // wake an idle wait
	restartNow  chan struct{}   // cancel a turn for restart --now
	cancelNow   chan struct{}   // cancel without restarting
	inTurn      atomic.Bool     // interruptible turn
	turning     atomic.Bool     // includes unclosed reminders for the timeline
	traffic     session.Traffic // per turn; ACP callbacks take its own lock

	// Only the runner goroutine accesses the ACP conversation.
	// Persist the marks, not the summary itself. After a restart the journal
	// or recall index supplies it again.
	recoveryDue, seedDue bool
	seed                 string
	model, effort        string
	skippedOpts          map[string]bool
	jobsSince            time.Time // reset the grace period for background jobs
	unclosed             unclosedState

	// Per-turn state resets on restart.
	turnTicket string
	turnRules  []string
	lastStop   string // stuck diagnostics together with traffic.Said
}

func (r *runner) acpID() acp.SessionId {
	r.mu.Lock()
	defer r.mu.Unlock()
	return acp.SessionId(r.acpSession)
}

func (r *runner) setACPID(id string) {
	r.mu.Lock()
	r.acpSession = id
	r.mu.Unlock()
}

// resetInjected forgets what the conversation holds: a new conversation
// needs the pool prompt and rules again, and the first chat turn is again
// the one that carries them.
func (r *runner) resetInjected() {
	r.mu.Lock()
	r.injected = nil
	r.delivered = time.Time{}
	r.mu.Unlock()
	r.saveOwn("reset injected prompt record", func(f *domain.SessionFields) {
		f.Injected, f.Delivered = nil, nil
	})
}

// saveOwn writes runner-owned session fields (JOB-196) so they survive a
// controller restart. It outlives the runner's ctx: a shutdown is when the
// state matters.
func (r *runner) saveOwn(what string, fn func(*domain.SessionFields)) {
	if r.id == "" || r.ctx == nil {
		return
	}
	ctx := context.WithoutCancel(r.ctx)
	if err := r.c.updateSessionFields(ctx, r.id, fn); err != nil {
		r.log.WarnContext(ctx, what, "err", err)
	}
}

// timePtr is t for a session field; the zero time is nil.
func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// setBackoff records the end of a rate limit or outage backoff, in memory
// and (JOB-196) in the session's fields, so a controller restart waits it
// out. A stop of this controller (ctx done) clears only the memory copy:
// the stored one is what the next controller has to honor.
func (r *runner) setBackoff(until time.Time) {
	r.mu.Lock()
	changed := !r.backoffUntil.Equal(until)
	r.backoffUntil = until
	r.mu.Unlock()
	// Most turns clear a backoff that was never set: no write for those.
	if !changed || r.ctx.Err() != nil {
		return
	}
	r.saveOwn("save backoff", func(f *domain.SessionFields) { f.BackoffUntil = timePtr(until) })
}

// waitBackoff holds the runner until a stored backoff has passed, before it
// claims or prompts: a controller restart in the middle of one does not
// forget the rate limit. A restart request ends the wait early (the caller
// checks wantsRestart); the backoff stays set.
func (r *runner) waitBackoff(ctx context.Context, conn *acp.ClientSideConnection) error {
	until := r.backoff()
	if until.IsZero() {
		return nil
	}
	for {
		d := until.Sub(r.c.now())
		if d <= 0 {
			r.setBackoff(time.Time{})
			return nil
		}
		r.log.InfoContext(ctx, "waiting out the provider backoff set before a restart", "until", until, "wait", d)
		select {
		case <-ctx.Done():
			return r.dropped(conn)
		case <-r.restartWake:
			return nil
		case <-r.c.after(d):
		}
	}
}

func (r *runner) backoff() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.backoffUntil
}

// startRunner drives a session only if its agent is configured here.
func (c *Controller) startRunner(cfg *config.Config, t domain.Ticket, f domain.SessionFields) {
	if _, ok := cfg.Agents[f.Agent]; !ok {
		return
	}
	c.super.mu.Lock()
	defer c.super.mu.Unlock()
	if c.super.runners == nil {
		c.super.runners = map[string]*runner{}
	}
	if _, ok := c.super.runners[t.ID]; ok {
		return
	}
	// Session and pool ride in ctx (JOB-49): every log call, store write
	// and span under the runner carries them.
	ctx := logctx.With(logctx.With(c.ctx, "session", t.ID), "pool", t.Pool)
	ctx, cancel := context.WithCancel(ctx)
	r := &runner{
		c: c, id: t.ID, pool: t.Pool, dir: c.root.SessionDir(t.ID),
		projectName: t.Project, traceParent: f.TraceParent, agent: f.Agent, repo: f.Repo,
		injected: f.Injected, systemDue: f.SystemDue,
		recoveryDue: f.RecoveryDue, seedDue: f.SeedDue,
		log: c.log, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), turnEnd: make(chan struct{}, 1),
		restartWake: make(chan struct{}, 1), restartNow: make(chan struct{}, 1),
		cancelNow: make(chan struct{}, 1),
	}
	if f.BackoffUntil != nil && f.BackoffUntil.After(c.now()) {
		r.backoffUntil = *f.BackoffUntil
	}
	if f.Delivered != nil {
		r.delivered = *f.Delivered
	}
	c.super.runners[t.ID] = r
	c.wg.Go(func() {
		defer close(r.done)
		r.run()
	})
}

// stopRunner ends a session's driver, agent and host, and waits for them.
func (c *Controller) stopRunner(id string) {
	r := c.super.lookup(id)
	if r != nil {
		r.mu.Lock()
		r.stopping = true
		r.mu.Unlock()
		r.cancel()
		<-r.done
	}
	c.stopHost(c.root.SessionDir(id))
}

func (r *runner) run() {
	defer func() {
		r.c.super.mu.Lock()
		delete(r.c.super.runners, r.id)
		r.c.super.mu.Unlock()
	}()
	for r.ctx.Err() == nil {
		err := r.session()
		if r.ctx.Err() != nil {
			return // controller restart or stop: the host keeps running
		}
		r.mu.Lock()
		stopping := r.stopping
		r.mu.Unlock()
		if stopping {
			return
		}
		if errors.Is(err, errRefresh) {
			continue
		}
		if errors.Is(err, errSuspended) {
			if !r.suspended() {
				return
			}
			continue
		}
		var end sessionEnd
		if errors.As(err, &end) {
			if end.permanent {
				// Before finish, which releases the ticket: no tick may start
				// another session into the same error.
				r.c.quarantinePool(context.WithoutCancel(r.ctx), r.pool, end.reason)
			}
			r.finish(end.resolution, end.reason)
			return
		}
		r.log.WarnContext(r.ctx, "session interrupted, restarting", "err", err)
		r.lifecycle("restart", attribute.String("error", err.Error()))
		if r.c.metrics != nil {
			r.c.metrics.Restarts.Add(r.ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool)))
		}
		if r.crashed() {
			r.finish(resolutionCrashed, fmt.Sprintf("%d restarts in %s: %v", scaleplan.RestartLimit, scaleplan.RestartWindow, err))
			return
		}
		select {
		case <-r.ctx.Done():
			return
		case <-r.c.after(r.c.opt.RestartDelay):
		}
	}
}

func (r *runner) crashed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	recent, exhausted := scaleplan.RunnerCrash(r.crashes, r.c.now())
	r.crashes = recent
	return exhausted
}

// lifecycle records one session lifecycle event (spawn, adopt, restart,
// end) as a span in the session's trace.
func (r *runner) lifecycle(event string, attrs ...attribute.KeyValue) {
	if r.c.tracer == nil {
		return
	}
	ctx := telemetry.WithTraceParent(r.ctx, r.traceParent)
	_, span := r.c.tracer.Start(ctx, "session "+event, trace.WithAttributes(append(attrs,
		telemetry.AttrSession.String(r.id), telemetry.AttrPool.String(r.pool),
		telemetry.AttrModel.String(r.model), telemetry.AttrEffort.String(r.effort))...))
	span.End()
}

// client is the ACP client side for this runner's connection. A read-only
// attention chat (#606) reads; it does not edit, run or delete until the
// operator writes.
func (r *runner) client() *session.Client {
	return &session.Client{
		Traffic: &r.traffic,
		TurnEnd: r.turnEnd,
		Refuse: func(kind *acp.ToolKind) bool {
			return r.c.super.isReadOnly(r.id) && !conversation.ReadOnlyTool(kind)
		},
	}
}

// finish closes the session ticket, which releases its claims and socket.
func (r *runner) finish(resolution, reason string) {
	r.log.InfoContext(r.ctx, "session ended", "resolution", resolution, "reason", reason)
	r.lifecycle("end", telemetry.AttrResolution.String(resolution))
	r.c.stopHost(r.dir)
	ctx := context.WithoutCancel(r.ctx)
	if resolution == resolutionCrashed || resolution == resolutionConfigFailed {
		// Pause before closing: a closed session frees a pool slot, and a
		// supervisor tick before the pause would start another (#237).
		// A rejected model repeats on every new session the same way.
		r.c.poolCrashed(r.pool, reason)
	}
	if r.c.metrics != nil {
		r.c.metrics.SessionsEnded.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool),
			telemetry.AttrResolution.String(resolution)))
	}
	if closed, err := store.Close(ctx, r.c.store, "controller", r.id, nil, resolution); err != nil && !errors.Is(err, domain.ErrClosed) {
		r.log.ErrorContext(r.ctx, "close session ticket", "err", err)
	} else if err == nil {
		r.c.countClose(ctx, closed)
	}
	if reason != "" {
		_, _ = store.AddComment(ctx, r.c.store, "controller", r.id, reason)
	}
	if resolution == resolutionCrashed {
		r.c.crashRelease(ctx, r.id)
	}
	r.c.endSession(ctx, r.c.config(), r.id, "session "+resolution)
}

// session runs one host connection until it drops or the session ends.
func (r *runner) session() error {
	t, err := r.c.store.Get(r.ctx, r.id)
	if err != nil {
		return err
	}
	if t.Status == domain.StatusClosed {
		return sessionEnd{resolution: t.Resolution}
	}
	fields, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return err
	}
	if end, ok := r.parkEnd(r.ctx, fields); ok {
		return end
	}
	fresh := !session.HostAlive(r.dir)
	if fresh {
		if fields.Suspended {
			return errSuspended
		}
		r.clearRestart()
		if err := r.c.spawnHost(t, fields); err != nil {
			var se *host.SpawnError
			if errors.As(err, &se) {
				// The host ran and its agent setup failed. connect() saw
				// this before StartDetached reported it (#904); restart,
				// counting toward the crash limit, as then.
				return fmt.Errorf("spawn: %w", err)
			}
			return sessionEnd{resolution: resolutionCrashed, reason: "spawn: " + err.Error(), permanent: host.Permanent(err)}
		}
		r.lifecycle("spawn")
		r.mu.Lock()
		r.systemDue = true
		r.mu.Unlock()
		r.saveOwn("record system rules due", func(f *domain.SessionFields) { f.SystemDue = true })
	} else {
		r.lifecycle("adopt")
	}
	nc, rd, welcome, err := session.Connect(r.ctx, r.dir)
	if err != nil {
		return err
	}
	defer func() { _ = nc.Close() }()
	r.mu.Lock()
	r.agentPid = welcome.AgentPid
	r.mu.Unlock()
	// A host whose agent was never initialized has not loaded the
	// conversation either, even when an earlier attempt spawned it.
	if welcome.Initialize == nil {
		fresh = true
	}

	conn := session.Attach(r.client(), nc, rd, r.log.With("session", r.id, "pool", r.pool))
	r.log.InfoContext(r.ctx, "connected to host", "host_pid", welcome.Pid, "agent_pid", welcome.AgentPid, "fresh", fresh, "busy", welcome.Busy)
	stale := !fresh && r.staleEnv(t, fields)
	if r.wantsRestart() && !welcome.Busy {
		return r.restart(nc)
	}
	if stale && !welcome.Busy && r.idle() {
		return r.refresh(nc)
	}

	ctx, disconnect := session.WatchConnection(r.ctx, nc, conn)
	defer disconnect()

	if err := r.openConversation(ctx, conn, welcome.Initialize, fresh, fields, t); err != nil {
		return err
	}

	if welcome.Busy {
		// A turn started by a previous controller is still running.
		select {
		case <-r.turnEnd:
		case <-ctx.Done():
			return r.dropped(conn)
		case <-r.restartNow:
			return r.restart(nc)
		}
		if r.wantsRestart() {
			return r.restart(nc)
		}
		r.afterTurn(ctx, conn, "")
		if stale && r.idle() {
			return r.refresh(nc)
		}
	} else {
		select {
		case <-r.turnEnd: // a turn that ended while no controller was attached
		default:
		}
	}
	return r.work(ctx, conn, nc, stale)
}

// errRefresh: the host was stopped so the next session() spawns it with the
// current env. run() restarts at once and does not count it as a crash.
var errRefresh = errors.New("host env refresh")

// staleEnv reports whether the adopted host's spec env differs from what a
// new host would get, e.g. after a deploy changed PATH or credentials.
func (r *runner) staleEnv(t domain.Ticket, f domain.SessionFields) bool {
	spec, err := session.Read(r.dir)
	if err != nil {
		return false
	}
	want, _, err := r.c.hostSpec(t, f)
	if err != nil {
		return false
	}
	return spec.EnvHash != want.EnvHash
}

// currentEnvStale is staleEnv for the session as stored now.
func (r *runner) currentEnvStale() bool {
	t, f, err := r.c.loadSession(r.ctx, r.id)
	return err == nil && r.staleEnv(t, f)
}

// idle: the session holds no in_progress ticket.
func (r *runner) idle() bool {
	held, err := r.c.store.List(r.ctx, store.Filter{Holder: r.id, Status: domain.StatusInProgress})
	return err == nil && len(held) == 0
}

// holdForJobs reports whether an idle session should stay open because
// its agent still runs background jobs it started (JOB-70). The hold
// lasts at most one lease from when jobs were first seen; past that the
// session may end, and the commands it kills are logged and commented
// on the session ticket.
func (r *runner) holdForJobs(ctx context.Context) bool {
	exe, _ := r.c.hostExe()
	jobs := session.BackgroundJobs(r.agentPid, exe)
	if len(jobs) == 0 {
		r.jobsSince = time.Time{}
		return false
	}
	if r.jobsSince.IsZero() {
		r.jobsSince = r.c.now()
		r.log.InfoContext(ctx, "idle session kept open for background jobs", "jobs", jobs)
	}
	if r.c.now().Sub(r.jobsSince) < r.c.leaseDur() {
		return true
	}
	r.log.WarnContext(ctx, "ending idle session with background jobs still running", "jobs", jobs)
	note := "Session ended with background jobs still running; they are killed with it:\n- " + strings.Join(jobs, "\n- ")
	_, _ = store.AddComment(ctx, r.c.store, "controller", r.id, note)
	return false
}

// requestRestart asks for a host restart. Without now it waits for the
// running turn, if any, to end.
func (r *runner) requestRestart(now bool) {
	r.mu.Lock()
	r.restartPending = true
	r.mu.Unlock()
	notify(r.restartWake)
	if now {
		notify(r.restartNow)
	}
}

func (r *runner) wantsRestart() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.restartPending
}

// clearRestart drops a pending request once a new host is about to spawn.
func (r *runner) clearRestart() {
	r.mu.Lock()
	r.restartPending = false
	r.mu.Unlock()
	for _, ch := range []chan struct{}{r.restartWake, r.restartNow} {
		select {
		case <-ch:
		default:
		}
	}
}

// restart stops the host on request. Like refresh it returns errRefresh,
// so run() respawns at once with a fresh spec and counts no crash. It skips
// afterTurn: held tickets stay claimed (the supervisor keeps heartbeating
// them) and the new host is prompted with them again.
func (r *runner) restart(nc net.Conn) error {
	r.log.InfoContext(r.ctx, "restarting host on request", "host_pid", session.HostPid(r.dir))
	r.lifecycle("restart_requested")
	return r.respawn(nc)
}

func (r *runner) crashCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, t := range r.crashes {
		if r.c.now().Sub(t) < scaleplan.RestartWindow {
			n++
		}
	}
	return n
}

// worktreeMissing reports whether the session's git worktree was deleted
// under a live host (only pools with a repo get one).
func (r *runner) worktreeMissing() bool {
	t, err := r.c.store.Get(r.ctx, r.id)
	if err != nil {
		return false
	}
	if repo, _ := r.c.sessionCheckout(r.c.config(), t); repo == "" {
		return false
	}
	_, err = os.Stat(r.c.sessionCwd(t))
	return errors.Is(err, fs.ErrNotExist)
}

func (r *runner) refresh(nc net.Conn) error {
	r.log.InfoContext(r.ctx, "refreshing host env", "host_pid", session.HostPid(r.dir))
	return r.respawn(nc)
}

func (r *runner) respawn(nc net.Conn) error {
	_ = nc.Close()
	r.c.stopHost(r.dir)
	return errRefresh
}

func (r *runner) dropped(conn *acp.ClientSideConnection) error {
	if r.ctx.Err() != nil {
		return r.ctx.Err()
	}
	select {
	case <-conn.Done():
		if ex, ok := host.ReadExit(r.dir); ok {
			if ex.OOMKill {
				// The pool's memory limit killed the agent; a restart would
				// hit it again (#388).
				return sessionEnd{resolution: resolutionOOM, reason: fmt.Sprintf("memory limit: agent OOM killed (%s)", ex.Reason)}
			}
			return fmt.Errorf("host exited: %s (code %d %s)", ex.Reason, ex.ExitCode, ex.Signal)
		}
		return errors.New("host connection lost")
	default:
		return errors.New("session interrupted")
	}
}
