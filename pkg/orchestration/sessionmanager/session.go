package sessionmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"

	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/logctx"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

const (
	defaultIdle     = 5 * time.Minute
	defaultChatIdle = time.Hour
	defaultTurn     = 2 * time.Hour
	resolutionIdle  = "idle"
	// Crashed is the resolution of a failed spawn or exhausted restart budget.
	Crashed              = "crashed"
	resolutionDrained    = "drained"
	resolutionScaledDown = "scaled_down"
	resolutionOOM        = "oom"
)

// One goroutine drives a runner. A controller restart builds another for
// each open session, restoring the stored fields below (JOB-196).
type runner struct {
	// Fixed at startup from the controller and session ticket.
	c                  *Manager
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
	conversation sessionrun.Conversation
	jobsSince    time.Time // reset the grace period for background jobs
	unclosed     sessionrun.Unclosed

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

// replaceConversation recovers when an agent forgets the session mid-turn.
func (r *runner) replaceConversation(ctx context.Context, conn *acp.ClientSideConnection) error {
	t, fields, err := r.c.LoadSession(ctx, r.id)
	if err != nil {
		return err
	}
	return r.conversation.Replace(ctx, conn, r.c.sessionCwd(t), fields)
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
	if err := r.c.UpdateSessionFields(ctx, r.id, fn); err != nil {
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
		d := until.Sub(r.c.Clock.Now())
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
		case <-r.c.Clock.After(d):
		}
	}
}

func (r *runner) backoff() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.backoffUntil
}

// StartRunner drives a session only if its agent is configured here.
func (c *Manager) StartRunner(cfg *config.Config, t domain.Ticket, f domain.SessionFields) {
	if _, ok := cfg.Agents[f.Agent]; !ok {
		return
	}
	c.Super.mu.Lock()
	defer c.Super.mu.Unlock()
	if _, ok := c.Super.runners[t.ID]; ok {
		return
	}
	// Session and pool ride in ctx (JOB-49): every log call, store write
	// and span under the runner carries them.
	ctx := logctx.With(logctx.With(c.Context, "session", t.ID), "pool", t.Pool)
	ctx, cancel := context.WithCancel(ctx)
	r := &runner{
		c: c, id: t.ID, pool: t.Pool, dir: c.Root.SessionDir(t.ID),
		projectName: t.Project, traceParent: f.TraceParent, agent: f.Agent, repo: f.Repo,
		injected: f.Injected, systemDue: f.SystemDue,
		log: c.Log, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), turnEnd: make(chan struct{}, 1),
		restartWake: make(chan struct{}, 1), restartNow: make(chan struct{}, 1),
		cancelNow: make(chan struct{}, 1),
	}
	r.conversation = sessionrun.Conversation{
		Dir: r.dir, Log: r.log, SeedDue: f.SeedDue, RecoveryDue: f.RecoveryDue,
		ResetInjected: r.resetInjected, SetID: r.setACPID, Dropped: r.dropped, Save: r.saveOwn,
		Edit: func(ctx context.Context, fn func(*domain.SessionFields)) error {
			return c.UpdateSessionFields(ctx, r.id, fn)
		},
		Recall: func(ctx context.Context) (string, error) { return journal.Load(ctx, c.Store, r.id) },
	}
	if f.BackoffUntil != nil && f.BackoffUntil.After(c.Clock.Now()) {
		r.backoffUntil = *f.BackoffUntil
	}
	if f.Delivered != nil {
		r.delivered = *f.Delivered
	}
	c.Super.runners[t.ID] = r
	c.Go(func() {
		defer close(r.done)
		r.run()
	})
}

// StopRunner ends a session's driver, agent and host, and waits for them.
func (c *Manager) StopRunner(id string) {
	r := c.Super.lookup(id)
	if r != nil {
		r.mu.Lock()
		r.stopping = true
		r.mu.Unlock()
		r.cancel()
		<-r.done
	}
	c.StopHost(c.Root.SessionDir(id))
}

func (r *runner) run() {
	defer func() {
		r.c.Super.mu.Lock()
		delete(r.c.Super.runners, r.id)
		r.c.Super.mu.Unlock()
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
		var end sessionrun.End
		if errors.As(err, &end) {
			if end.Permanent {
				// Before finish, which releases the ticket: no tick may start
				// another session into the same error.
				r.c.QuarantinePool(context.WithoutCancel(r.ctx), r.pool, end.Reason)
			}
			r.finish(end.Resolution, end.Reason)
			return
		}
		r.log.WarnContext(r.ctx, "session interrupted, restarting", "err", err)
		r.lifecycle("restart", attribute.String("error", err.Error()))
		r.c.Metrics.Restarts.Add(r.ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool)))
		if r.crashed() {
			r.finish(Crashed, fmt.Sprintf("%d restarts in %s: %v", scaleplan.RestartLimit, scaleplan.RestartWindow, err))
			return
		}
		select {
		case <-r.ctx.Done():
			return
		case <-r.c.Clock.After(r.c.Options.RestartDelay):
		}
	}
}

func (r *runner) crashed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	recent, exhausted := scaleplan.RunnerCrash(r.crashes, r.c.Clock.Now())
	r.crashes = recent
	return exhausted
}

// finish closes the session ticket, which releases its claims and socket.
func (r *runner) finish(resolution, reason string) {
	r.log.InfoContext(r.ctx, "session ended", "resolution", resolution, "reason", reason)
	r.lifecycle("end", telemetry.AttrResolution.String(resolution))
	r.c.StopHost(r.dir)
	ctx := context.WithoutCancel(r.ctx)
	if resolution == Crashed || resolution == sessionrun.ConfigFailed {
		// Pause before closing: a closed session frees a pool slot, and a
		// supervisor tick before the pause would start another (#237).
		// A rejected model repeats on every new session the same way.
		r.c.PoolCrashed(r.pool, reason)
	}
	r.c.Metrics.SessionsEnded.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool),
		telemetry.AttrResolution.String(resolution)))
	if closed, err := r.c.Store.Close(ctx, "controller", r.id, nil, resolution); err != nil && !errors.Is(err, domain.ErrClosed) {
		r.log.ErrorContext(r.ctx, "close session ticket", "err", err)
	} else if err == nil {
		r.c.CountClose(ctx, closed)
	}
	if reason != "" {
		_, _ = r.c.Store.AddComment(ctx, "controller", r.id, reason)
	}
	if resolution == Crashed {
		r.c.CrashRelease(ctx, r.id)
	}
	r.c.EndSession(ctx, r.c.Config(), r.id, "session "+resolution)
}

// session runs one host connection until it drops or the session ends.
func (r *runner) session() error {
	t, err := r.c.Store.Get(r.ctx, r.id)
	if err != nil {
		return err
	}
	if t.Status == domain.StatusClosed {
		return sessionrun.End{Resolution: t.Resolution}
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
			return sessionrun.End{Resolution: Crashed, Reason: "spawn: " + err.Error(), Permanent: host.Permanent(err)}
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

	if err := r.conversation.Open(ctx, conn, welcome.Initialize, fresh, fields, func() string { return r.c.sessionCwd(t) }); err != nil {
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
	want, _, err := r.c.HostSpec(t, f)
	if err != nil {
		return false
	}
	return spec.EnvHash != want.EnvHash
}

// currentEnvStale is staleEnv for the session as stored now.
func (r *runner) currentEnvStale() bool {
	t, f, err := r.c.LoadSession(r.ctx, r.id)
	return err == nil && r.staleEnv(t, f)
}

// idle: the session holds no in_progress ticket.
func (r *runner) idle() bool {
	held, err := r.c.Store.List(r.ctx, store.Filter{Holder: r.id, Status: domain.StatusInProgress})
	return err == nil && len(held) == 0
}

// holdForJobs reports whether an idle session should stay open because
// its agent still runs background jobs it started (JOB-70). The hold
// lasts at most one lease from when jobs were first seen; past that the
// session may end, and the commands it kills are logged and commented
// on the session ticket.
func (r *runner) holdForJobs(ctx context.Context) bool {
	exe, _ := r.c.HostExe()
	jobs := session.BackgroundJobs(r.agentPid, exe)
	if len(jobs) == 0 {
		r.jobsSince = time.Time{}
		return false
	}
	if r.jobsSince.IsZero() {
		r.jobsSince = r.c.Clock.Now()
		r.log.InfoContext(ctx, "idle session kept open for background jobs", "jobs", jobs)
	}
	if r.c.Clock.Now().Sub(r.jobsSince) < r.c.LeaseDur() {
		return true
	}
	r.log.WarnContext(ctx, "ending idle session with background jobs still running", "jobs", jobs)
	note := "Session ended with background jobs still running; they are killed with it:\n- " + strings.Join(jobs, "\n- ")
	_, _ = r.c.Store.AddComment(ctx, "controller", r.id, note)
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
		if r.c.Clock.Now().Sub(t) < scaleplan.RestartWindow {
			n++
		}
	}
	return n
}

// worktreeMissing reports whether the session's git worktree was deleted
// under a live host (only pools with a repo get one).
func (r *runner) worktreeMissing() bool {
	t, err := r.c.Store.Get(r.ctx, r.id)
	if err != nil {
		return false
	}
	if repo, _ := r.c.sessionCheckout(r.c.Config(), t); repo == "" {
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
	r.c.StopHost(r.dir)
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
				return sessionrun.End{Resolution: resolutionOOM, Reason: fmt.Sprintf("memory limit: agent OOM killed (%s)", ex.Reason)}
			}
			return fmt.Errorf("host exited: %s (code %d %s)", ex.Reason, ex.ExitCode, ex.Signal)
		}
		return errors.New("host connection lost")
	default:
		return errors.New("session interrupted")
	}
}

// work claims and prompts tickets until the pool has none for idle_timeout.
// A stale host is refreshed after the first turn that leaves it idle.
func (r *runner) work(ctx context.Context, conn *acp.ClientSideConnection, nc net.Conn, stale bool) error {
	pool, havePool := r.c.Config().Pools[r.pool]
	def := defaultIdle
	if pool.Chat() {
		def = defaultChatIdle
	}
	idle := config.Duration(pool.IdleTimeout, def)
	idleSince := r.c.Clock.Now()
	for {
		// Taken before anything below reads the store (messages, then the
		// claim): work committed after it closes this channel, so the wait
		// at the end of the loop ends at once (JOB-197).
		wake := r.c.Scheduler.ReadyChan(r.pool)
		if r.wantsRestart() {
			return r.restart(nc)
		}
		if r.worktreeMissing() {
			// Every tool call fails in a deleted cwd, so turns would only
			// claim and drop tickets. Respawning recreates the worktree
			// (spawnHost) and keeps the conversation and claims.
			r.log.WarnContext(ctx, "session worktree missing, respawning host",
				"caller", "runner.worktreeMissing", "host_pid", session.HostPid(r.dir))
			r.lifecycle("worktree_missing")
			return r.respawn(nc)
		}
		// Config options (#304) change only between turns: jcode refuses
		// a change while a prompt runs. A reload or `session config`
		// shows up here before the next message or claim.
		if err := r.applyConfig(ctx, conn); err != nil {
			return err
		}
		// A backoff the previous controller left is honored before any
		// prompt (JOB-196).
		if err := r.waitBackoff(ctx, conn); err != nil {
			return err
		}
		if r.wantsRestart() {
			continue
		}
		// Queued messages go before the next claim, so also after each turn.
		if err := r.deliver(ctx, conn); err != nil {
			return err
		}
		// The env a new host would get can change while this one is live
		// (a deploy restarts the controller with a new binary, a reload
		// changes agent env). Re-check between turns so the next turn runs
		// in the current env; refresh keeps the conversation and claims.
		if r.currentEnvStale() {
			return r.refresh(nc)
		}
		if r.c.Scheduler.Drained(r.pool) && r.idle() {
			return sessionrun.End{Resolution: resolutionDrained}
		}
		// A cordoned session (#281) finishes what it holds and claims
		// nothing new. Scale and drain cordons then end it; a manual one
		// keeps it open and out of rotation.
		cordon := r.c.SessionCordon(ctx, r.id)
		if pool.MaxTickets > 0 {
			// A single-use session (JOB-189) counts the ticket it closed. One
			// it released onto a wait or a timed defer that hands it back
			// parks the session: suspended, in no slot count.
			if r.settleClaimed(ctx) {
				if pt := r.parkedTicket(ctx); pt != "" {
					return r.park(nc, pt)
				}
			}
			if cordon == nil && r.ticketsWorked(ctx) >= pool.MaxTickets {
				cordon = &domain.Cordon{Reason: domain.CordonTickets, By: "controller", At: r.c.Clock.Now()}
			}
		}
		t, err := r.claimWork(ctx, pool, cordon)
		switch {
		case errors.Is(err, domain.ErrNoWork):
			if r.delivered.After(idleSince) {
				idleSince = r.delivered
			}
			if havePool && r.c.Clock.Now().Sub(idleSince) > idle {
				// A manually cordoned session stays for whoever cordoned
				// it; a warm pool keeps min_sessions (or the manual
				// target) open with no work.
				switch {
				case cordon != nil || r.c.KeepWarm(ctx, r.pool) || r.holdForJobs(ctx) || r.c.Outages.Paused(r.pool):
					idleSince = r.c.Clock.Now()
				case r.prestarted():
					return r.suspend(nc)
				default:
					return sessionrun.End{Resolution: resolutionIdle}
				}
			}
			select {
			case <-ctx.Done():
				return r.dropped(conn)
			case <-r.restartWake:
			case <-wake:
			case <-r.c.Clock.After(r.c.Options.Poll):
			}
			continue
		case err != nil:
			if ctx.Err() != nil {
				return r.dropped(conn)
			}
			return err
		}
		r.c.Metrics.Claims.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool)))
		claimedAt := r.c.Clock.Now()
		r.saveOwn("record claim time", func(f *domain.SessionFields) { f.LastClaim = &claimedAt })
		if pool.MaxTickets > 0 {
			r.markClaimed(ctx, t.ID)
		}
		if err := r.workTicket(ctx, conn, nc, t); err != nil {
			return err
		}
		if stale && r.idle() {
			return r.refresh(nc)
		}
		idleSince = r.c.Clock.Now()
	}
}

// Cordons restrict claims to a specific ticket. An outage pauses all claims
// but must not keep a drained session open.
func (r *runner) claimWork(ctx context.Context, pool config.Pool, cordon *domain.Cordon) (domain.Ticket, error) {
	var id string
	if cordon != nil {
		id = r.c.cordonedWork(ctx, r.id)
		if id == "" && !r.holdForJobs(ctx) {
			switch cordon.Reason {
			case domain.CordonScale:
				return domain.Ticket{}, sessionrun.End{Resolution: resolutionScaledDown}
			case domain.CordonDrain:
				return domain.Ticket{}, sessionrun.End{Resolution: resolutionDrained}
			case domain.CordonTickets:
				return domain.Ticket{}, sessionrun.End{Resolution: resolutionTicketLimit}
			}
		}
	}
	if pool.Chat() || r.c.Outages.Paused(r.pool) || (cordon != nil && id == "") {
		return domain.Ticket{}, domain.ErrNoWork
	}
	if id != "" {
		t, _, err := r.c.Store.Claim(ctx, id, r.id, r.c.LeaseDur())
		if err != nil && ctx.Err() == nil {
			err = domain.ErrNoWork // closed or reassigned meanwhile; look again
		}
		return t, err
	}
	t, _, err := r.c.Store.ClaimNext(ctx, ClaimNext(r.c.Config(), r.pool, r.repo, store.ClaimNext{
		Project: r.project(), Pool: r.pool, Holder: r.id, Lease: r.c.LeaseDur(),
	}))
	return t, err
}

func (r *runner) workTicket(ctx context.Context, conn *acp.ClientSideConnection, nc net.Conn, t domain.Ticket) error {
	comments, err := r.c.Store.Comments(ctx, t.ID)
	if err != nil {
		return err
	}
	r.turnTicket = t.ID
	defer func() { r.turnTicket = "" }()
	text := slotprovider.Prompt(r.c.SlotEnv(ctx, t)) + r.ticketPrompt(t, comments)
	interrupted, err := r.interruptible(ctx, conn, sessionrun.Prompt{Text: text})
	if err != nil {
		return err
	}
	if r.wantsRestart() {
		return r.restart(nc) // keep the claim for the restarted host
	}
	if interrupted {
		if err := r.deliver(ctx, conn); err != nil {
			return err
		}
	}
	r.afterTurn(ctx, conn, t.ID)
	return r.unclosed.CheckStuck(r.lastStop, r.traffic.Said)
}

func (r *runner) project() string { return r.c.project(r.ctx, r.id, r.pool) }

func (c *Manager) project(ctx context.Context, id, pool string) string {
	if p, ok := c.Config().Pools[pool]; ok {
		return p.Project
	}
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return c.Config().DefaultProject
	}
	return t.Project
}

// turn sends one prompt and waits for the agent to finish it.
func (r *runner) turn(ctx context.Context, conn *acp.ClientSideConnection, prompt sessionrun.Prompt) error {
	agent := sessionrun.Agent{
		Conn: conn, SessionID: r.acpID, SetBackoff: r.setBackoff,
		Log: r.log, Clock: r.c.Clock, Backoff: r.c.Options.Backoff,
		Replace: func() (string, error) {
			r.lifecycle("acp_session_unknown")
			if err := r.replaceConversation(ctx, conn); err != nil {
				return "", err
			}
			return r.conversation.TakeSeed(ctx), nil
		},
	}
	timeout := config.Duration(r.c.Config().Pools[r.pool].TurnTimeout, defaultTurn)
	stop := agent.LimitTurn(ctx, timeout)
	defer stop()
	resumed, summary := r.conversation.TakeRecovery(ctx)
	var res acp.PromptResponse
	var err error
	r.traffic.Reset()
	r.turning.Store(true)
	turned := r.recordTurnStart(ctx)
	defer func() {
		r.lastStop = string(res.StopReason)
		if err != nil {
			r.lastStop = "error"
		}
		r.recordTurnEnd(ctx, turned, r.lastStop)
		r.turning.Store(false)
		// Count once after retries. A shutdown is not a turn outcome.
		if ctx.Err() == nil {
			r.c.Metrics.Turns.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(
				telemetry.AttrPool.String(r.pool), telemetry.AttrStopReason.String(r.lastStop)))
		}
	}()
	prompt.Ticket, prompt.Rules = r.turnTicket, r.turnRules
	prompt.Model, prompt.Effort = r.conversation.Model, r.conversation.Effort
	res, err = agent.Send(ctx, prompt, resumed, summary)
	if errors.Is(err, sessionrun.ErrAgentStuck) {
		// Reconnecting would keep the stuck agent. Respawn and retry the claim.
		r.log.WarnContext(ctx, "agent stuck busy, respawning host", "host_pid", session.HostPid(r.dir))
		r.lifecycle("agent_stuck_busy")
		r.c.StopHost(r.dir)
		return errRefresh
	}
	if err != nil {
		if ctx.Err() != nil {
			return r.dropped(conn)
		}
		return err
	}
	r.log.InfoContext(ctx, "turn finished", "stop_reason", res.StopReason)
	return nil
}

// afterTurn records the turn and commits any outstanding claim releases.
func (r *runner) afterTurn(ctx context.Context, conn *acp.ClientSideConnection, ticketID string) {
	r.c.IndexJournal(ctx, r.id, r.pool, ticketID)
	var remind func(sessionrun.Prompt) error
	if ticketID != "" {
		remind = func(p sessionrun.Prompt) error { return r.turn(ctx, conn, p) }
	}
	for _, t := range r.unclosed.Check(ctx, r.c.Store.List, r.id, r.c.Clock.Now, remind) {
		cl := store.Claim{TicketID: t.ID, Holder: r.id, Fence: t.Fence}
		now := r.c.Clock.Now()
		history, err := r.c.Store.History(ctx, t.ID)
		if err != nil {
			history = nil
		}
		_, outage := r.c.Outages.Hold(t)
		outcome, deferAfter := sessionrun.UnclosedRelease(now, history, outage)
		if _, err := r.c.Store.Release(ctx, "", t.ID, &cl, outcome); err != nil {
			continue
		}
		r.unclosed.Released()
		if !deferAfter.IsZero() {
			_, _ = r.c.Store.Update(ctx, "controller", t.ID, store.Update{DeferUntil: &deferAfter})
		}
		r.log.WarnContext(ctx, "released unclosed ticket", "ticket", t.ID, "failure", !deferAfter.IsZero())
		r.c.StepEvent(ctx, r.c.Config(), t)
	}
}

func (r *runner) ticketPrompt(t domain.Ticket, comments []domain.Comment) string {
	parts := r.c.Assemble(r.ctx, r.turnSpec(turnTicket, &t, true), PromptPart{Source: "ticket", Text: TicketPromptText("", t, comments)})
	return r.useParts(parts)
}

// turnSpec describes this session's next turn. It takes the pending
// system flag: system rules go out once per host.
func (r *runner) turnSpec(kind string, t *domain.Ticket, poolPrompt bool) sessionrun.Turn {
	r.mu.Lock()
	sys := r.systemDue
	r.systemDue = false
	r.mu.Unlock()
	if sys {
		r.saveOwn("clear system rules due", func(f *domain.SessionFields) { f.SystemDue = false })
	}
	return sessionrun.Turn{
		Session: r.id, Pool: r.pool, Agent: r.agent, Project: r.projectName,
		Kind: kind, Ticket: t, System: sys, PoolPrompt: poolPrompt,
	}
}

// useParts drops rule parts the conversation already holds (#397),
// records which rules the prompt carries and returns its text.
func (r *runner) useParts(parts []PromptPart) string {
	return sessionrun.JoinParts(r.useSend(parts))
}

// useSend is useParts returning the parts to send.
func (r *runner) useSend(parts []PromptPart) []PromptPart {
	r.mu.Lock()
	send, all, next := sessionrun.Dedupe(r.c.Config(), r.injected, parts)
	changed := !maps.Equal(next, r.injected)
	r.injected = next
	r.mu.Unlock()
	if changed {
		r.saveOwn("save injected prompt record", func(f *domain.SessionFields) { f.Injected = next })
	}
	r.c.recordInjected(r.pool, all)
	r.turnRules = sessionrun.RuleNames(send)
	if len(r.turnRules) > 0 {
		r.log.InfoContext(r.ctx, "prompt rules applied", "rules", strings.Join(r.turnRules, ","))
	}
	return send
}

// TicketPromptText includes outstanding review findings alongside recent comments.
func TicketPromptText(poolPrompt string, t domain.Ticket, comments []domain.Comment) string {
	return sessionrun.TicketPrompt(poolPrompt, t, comments, changesPrompt(t))
}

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
	t, err := c.Store.Create(ctx, actor, store.NewTicket{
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
