package control

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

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
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

const (
	defaultIdle       = 5 * time.Minute
	defaultChatIdle   = time.Hour
	defaultTurn       = 2 * time.Hour
	hostLease         = 30 * time.Minute
	crashWindow       = 10 * time.Minute
	maxCrashes        = 3
	unclosedDeferral  = 10 * time.Minute
	resolutionIdle    = "idle"
	resolutionCrashed = "crashed"
	// resolutionStuck ends a session whose turns keep leaving tickets unclosed
	// (e.g. a host whose tools all fail), so a fresh host replaces it.
	resolutionStuck = "stuck"
	maxUnclosed     = 2
)

// runner drives one session: keeps its host alive, speaks ACP to the agent
// through it, and feeds it tickets.
//
// A controller restart builds a new runner for each open session and adopts
// its host. Each field below says what the new runner does with it (JOB-196):
// "stored" is kept in SessionFields, "recomputed" is read from the store,
// journal or host at adopt, "reset" starts empty on purpose.
type runner struct {
	c    *Controller // process: the new controller's
	id   string      // process: the session ticket id
	pool string      // process: from the ticket; "" for manual sessions
	// unclosed counts consecutive turns that ended still holding a ticket.
	// Reset: a restart gives the session a fresh count; the ticket's own
	// retry limit still bounds a loop (releasedUnclosedBefore reads the store).
	unclosed int
	dir      string // process: the session directory
	log      *slog.Logger
	// traceParent is the session trace (SessionFields.TraceParent).
	// Stored.
	traceParent string
	// agent and projectName are the session's, for prompt rule matching.
	// Recomputed from the ticket in startRunner.
	agent, projectName string
	// repo is the pool repo key the session was started for (JOB-207),
	// SessionFields.Repo. Fixed for the session's life.
	repo string
	// systemDue is set when a host starts (new or respawned): its next
	// turn carries the system prompt rules. Guarded by mu. Stored
	// (SessionFields.SystemDue): a restart between a spawn and the first
	// turn must not drop them. An adopted host keeps the stored value.
	systemDue bool
	// turnRules are the prompt rules in the current prompt, sent in its
	// _meta so the host journal records which applied (#205). Reset: per turn.
	turnRules []string
	// injected maps rule name to the hash of the text this conversation
	// last received (#397), mirrored in SessionFields.Injected. Reset with
	// a new conversation. Guarded by mu. Stored.
	injected map[string]string

	ctx    context.Context // process
	cancel context.CancelFunc
	done   chan struct{}

	mu sync.Mutex
	// turnEnd is signalled by _jobshop/turn_end. Reset: session() drains it
	// when no turn is running.
	turnEnd chan struct{}
	// crashes are the recent restart times for the crash limit. Reset: a
	// controller restart is not a host crash.
	crashes []time.Time
	// stopping is set by stopRunner. Process: a new runner is not stopping.
	stopping bool
	agentPid int // recomputed: from the host's welcome; 0 until connected
	// jobsSince is when an idle check first saw background jobs
	// (holdForJobs); zero when there are none. Runner goroutine only.
	// Reset: the grace period for background jobs starts again.
	jobsSince time.Time

	// lastStop is the stop reason of the last turn, recorded with the
	// agent text (traffic.Said) when a session ends stuck (#301). Reset:
	// diagnostics for the next turn only.
	lastStop string
	// backoffUntil is set while the agent's provider is rate limited and the
	// runner waits to retry the same turn. Stored (SessionFields.BackoffUntil):
	// the new runner waits it out before its next prompt (waitBackoff). This
	// copy is what gauges and session list read.
	backoffUntil time.Time
	// restartPending is set by session.restart: the host is stopped and
	// respawned at the next point where no turn runs. restartWake wakes an
	// idle wait; restartNow cancels the running turn (--now). Reset: a
	// request not yet served is dropped by a controller restart (the operator
	// asks again); an env change is caught by staleEnv instead.
	restartPending bool
	restartWake    chan struct{}
	restartNow     chan struct{}
	// cancelNow is session.cancel (#535): interruptible cancels the
	// running turn and sends nothing. inTurn is set while one runs.
	// Reset: a cancel is for a turn that a restart has already interrupted.
	cancelNow chan struct{}
	inTurn    atomic.Bool // reset: no turn runs in a new runner
	// turning is set while turn runs, also for the unclosed reminder that
	// inTurn does not cover. The timeline reads it (JOB-184). Reset.
	turning atomic.Bool
	// traffic holds the running turn's open tool calls (session list,
	// JOB-54) and the agent's text tail. Reset when a turn starts. It has
	// its own lock: the ACP callbacks write it.
	traffic session.Traffic
	// seed is a journal summary for a conversation that could not be
	// reloaded; the next turn's prompt starts with it. seedDue is stored
	// (SessionFields.SeedDue); after a restart takeSeed recomputes the
	// text from the host journal and the recall index. Guarded by mu.
	seed    string
	seedDue bool
	// acpSession is the ACP session id turns prompt (SessionFields.ACPSession).
	// A turn replaces it when the agent no longer knows it (JOB-65). Under mu.
	// Stored.
	acpSession string
	// context is a prompt block for the model only, set by deliver for
	// the next turn (session.send context). Reset: deliver sets it and the
	// same turn takes it, so nothing is pending between turns.
	context string
	// promptAttachments belongs to the runner goroutine and is consumed by the next turn.
	// Reset: like context, set and used within one deliver.
	promptAttachments  []acp.ContentBlock
	promptPresentation *rpc.PromptPresentation // reset: per turn
	// resumed is set when a new host takes over an existing conversation
	// (restart, crash, respawn, self-deploy); the next prompt starts with
	// recoveryNote. Stored (SessionFields.RecoveryDue): a controller restart
	// before that prompt must not drop the note. Guarded by mu.
	resumed bool
	// turnTicket is the ticket the current prompt works on, sent in the
	// prompt's _meta so journal shipping can tag rows with it. Reset: per turn.
	turnTicket string
	// delivered is when deliver last ran a message turn; it resets the
	// idle timer, so a chat session lives while its thread is active.
	// Written under mu (session.prompt reads it); the runner goroutine
	// reads it without. Stored (SessionFields.Delivered): a restarted chat
	// is not at its first message turn, so it takes no pool prompt turn
	// again. The idle window restarts at adopt (idleSince). Zeroed with a
	// new conversation (resetInjected).
	delivered time.Time
	// There is no lastClaim field: the claim time is SessionFields.LastClaim
	// (stored), which the scaler reads to cordon the least recently used first.

	// skipped are config option ids already logged as not advertised.
	// Reset: one more warning per restart.
	skipped map[string]bool
	// model and effort are the agent's current values (#304). Recomputed:
	// applyConfig sets them from the stored fields at the top of work.
	model, effort string
}

func (r *runner) setTurnTicket(id string) {
	r.mu.Lock()
	r.turnTicket = id
	r.mu.Unlock()
}

// promptMeta is the session/prompt _meta: the ticket and the prompt rules
// in the prompt, if any.
func (r *runner) promptMeta() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := map[string]any{}
	if r.turnTicket != "" {
		m[journal.MetaTicket] = r.turnTicket
	}
	if len(r.turnRules) > 0 {
		m[metaRules] = r.turnRules
	}
	if r.model != "" {
		m[journal.MetaModel] = r.model
	}
	if r.effort != "" {
		m[journal.MetaEffort] = r.effort
	}
	if len(m) == 0 {
		return nil
	}
	return m
}

// metaRules is the session/prompt _meta key listing the prompt rules the
// prompt carries; the host journals it with the prompt.
const metaRules = "jobshop/rules"

func (r *runner) setTurnRules(names []string) {
	r.mu.Lock()
	r.turnRules = names
	r.mu.Unlock()
}

// newConversation starts a new ACP session in place of one the agent could
// not reload, and queues a summary of the old one from the host journal.
func (r *runner) newConversation(ctx context.Context, conn *acp.ClientSideConnection, cwd string, fields *domain.SessionFields) error {
	// The agent holds none of the old conversation: resend everything.
	r.resetInjected()
	fields.Injected = nil
	ns, err := conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{}})
	if err != nil {
		return fmt.Errorf("session/new: %w", err)
	}
	summary, source := r.summarize(ctx)
	return r.adoptConversation(ctx, fields, ns.SessionId, ns.ConfigOptions, summary, source)
}

// adoptConversation makes the new ACP session id the session's conversation
// and queues summary, the earlier conversation's, for its first prompt.
func (r *runner) adoptConversation(ctx context.Context, fields *domain.SessionFields, id acp.SessionId, opts []acp.SessionConfigOption, summary, source string) error {
	if summary == "" {
		r.log.WarnContext(ctx, "new conversation has no summary", "old", fields.ACPSession,
			"reason", "no journal frames and no indexed summary")
	}
	r.mu.Lock()
	r.seed, r.seedDue = summary, true
	r.mu.Unlock()
	r.log.WarnContext(ctx, "started a new conversation", "old", fields.ACPSession, "new", id,
		"path", "new+summary", "summary_bytes", len(summary), "summary_source", source)
	fields.ACPSession = string(id)
	noteAdvertised(fields, opts)
	r.setACPID(fields.ACPSession)
	if err := r.saveFields(*fields); err != nil {
		return err
	}
	// Stored with the new ACP id: a controller restart before the next
	// prompt rebuilds the summary instead of dropping it (JOB-196).
	r.saveOwn("record summary due", func(f *domain.SessionFields) { f.SeedDue = true })
	return nil
}

// summarize builds the summary of the earlier conversation from the host
// journal, or from the summary indexed for recall when the journal is gone
// (JOB-14). source names which.
func (r *runner) summarize(ctx context.Context) (summary, source string) {
	frames, _, err := host.ReadJournal(filepath.Join(r.dir, host.JournalFile), 0)
	if err != nil {
		r.log.WarnContext(ctx, "read journal for summary", "err", err)
	}
	summary = host.Summarize(frames, host.DefaultSummaryBytes)
	if summary != "" {
		return summary, "journal"
	}
	s, err := journal.Load(ctx, r.c.store, r.id)
	if err != nil {
		r.log.WarnContext(ctx, "load indexed journal summary", "err", err)
	}
	return clipSummary(s, host.DefaultSummaryBytes), "recall index"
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

// replaceConversation opens a new conversation, seeded with the journal
// summary, in place of one the agent rejected mid-session.
func (r *runner) replaceConversation(ctx context.Context, conn *acp.ClientSideConnection) error {
	t, err := r.c.store.Get(ctx, r.id)
	if err != nil {
		return err
	}
	fields, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return err
	}
	r.resetInjected()
	return r.newConversation(ctx, conn, r.c.sessionCwd(t), &fields)
}

// clipSummary keeps s within n bytes: its header line and its newest
// text, since the indexed summary is larger than a prompt seed.
func clipSummary(s string, n int) string {
	if len(s) <= n {
		return s
	}
	const gap = "\n\n[... earlier items omitted ...]\n\n"
	head, _, _ := strings.Cut(s, "\n")
	keep := max(n-len(head)-len(gap), 0)
	tail := s[len(s)-keep:]
	for len(tail) > 0 && !utf8.RuneStart(tail[0]) {
		tail = tail[1:]
	}
	return head + gap + tail
}

// recoveryNote opens the first prompt after a host respawn. The agent may
// have pushed, commented or closed before it stopped, and repeating that
// (a second PR, a duplicate comment) is worse than checking first.
const recoveryNote = "Note: this session was resumed after a restart, crash, respawn or deploy. " +
	"Before repeating any outside action (push, PR, issue or ticket comment, close), " +
	"check your worktree (`git status`, `git log`), the remote branch and GitHub, " +
	"and `jobshop ticket show` for what already happened."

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

// saveInjected stores the injected record in the session's fields.
func (r *runner) saveInjected(m map[string]string) {
	r.saveOwn("save injected prompt record", func(f *domain.SessionFields) { f.Injected = m })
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

// setResumed marks the next prompt as the first after a host took over the
// conversation; the mark is stored until that prompt takes it.
func (r *runner) setResumed() {
	r.mu.Lock()
	r.resumed = true
	r.mu.Unlock()
	r.saveOwn("record recovery note due", func(f *domain.SessionFields) { f.RecoveryDue = true })
}

func (r *runner) takeResumed() bool {
	r.mu.Lock()
	v := r.resumed
	r.resumed = false
	r.mu.Unlock()
	if v {
		r.saveOwn("clear recovery note due", func(f *domain.SessionFields) { f.RecoveryDue = false })
	}
	return v
}

// takeSeed returns the journal summary the next prompt starts with, or "".
// After a controller restart only the stored mark is left: the summary is
// built again from the journal.
func (r *runner) takeSeed(ctx context.Context) string {
	r.mu.Lock()
	s, due := r.seed, r.seedDue
	r.seed, r.seedDue = "", false
	r.mu.Unlock()
	if !due {
		return s
	}
	r.saveOwn("clear summary due", func(f *domain.SessionFields) { f.SeedDue = false })
	if s == "" {
		var source string
		s, source = r.summarize(ctx)
		r.log.InfoContext(ctx, "rebuilt the summary of the earlier conversation after a restart", "summary_bytes", len(s), "summary_source", source)
	}
	return s
}

// providerNetRetries bounds prompt retries after provider transport
// errors. With the doubling backoff capped at 15x Options.Backoff this is
// a few minutes in production before the turn fails as before.
const providerNetRetries = 6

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

func (c *Controller) startRunner(t domain.Ticket) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.runners[t.ID]; ok {
		return
	}
	// Session and pool ride in ctx (JOB-49): every log call, store write
	// and span under the runner carries them.
	ctx := logctx.With(logctx.With(c.ctx, "session", t.ID), "pool", t.Pool)
	ctx, cancel := context.WithCancel(ctx)
	r := &runner{
		c: c, id: t.ID, pool: t.Pool, dir: c.root.SessionDir(t.ID),
		log: c.log, ctx: ctx, cancel: cancel,
		done: make(chan struct{}), turnEnd: make(chan struct{}, 1),
		restartWake: make(chan struct{}, 1), restartNow: make(chan struct{}, 1),
		cancelNow: make(chan struct{}, 1),
	}
	if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
		r.traceParent = f.TraceParent
		r.agent = f.Agent
		r.repo = f.Repo
		r.injected = f.Injected
		r.systemDue = f.SystemDue
		if f.BackoffUntil != nil && f.BackoffUntil.After(c.now()) {
			r.backoffUntil = *f.BackoffUntil
		}
		if f.Delivered != nil {
			r.delivered = *f.Delivered
		}
		r.seedDue, r.resumed = f.SeedDue, f.RecoveryDue
	}
	r.projectName = t.Project
	c.runners[t.ID] = r
	c.wg.Go(func() {
		defer close(r.done)
		r.run()
	})
}

// liveRunners returns the ids of sessions with a running driver.
func (c *Controller) liveRunners() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := make([]string, 0, len(c.runners))
	for id := range c.runners {
		ids = append(ids, id)
	}
	return ids
}

// stopRunner ends a session's driver, agent and host, and waits for them.
func (c *Controller) stopRunner(id string) {
	c.mu.Lock()
	r := c.runners[id]
	c.mu.Unlock()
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
		r.c.mu.Lock()
		delete(r.c.runners, r.id)
		r.c.mu.Unlock()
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
		var end errSessionEnd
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
		r.c.metrics.Restarts.Add(r.ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool)))
		if r.crashed() {
			r.finish(resolutionCrashed, fmt.Sprintf("%d restarts in %s: %v", maxCrashes, crashWindow, err))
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
	now := r.c.now()
	keep := r.crashes[:0]
	for _, t := range r.crashes {
		if now.Sub(t) < crashWindow {
			keep = append(keep, t)
		}
	}
	keep = append(keep, now)
	r.crashes = keep
	return len(r.crashes) > maxCrashes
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
	r.c.metrics.SessionsEnded.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool),
		telemetry.AttrResolution.String(resolution)))
	if _, err := store.Close(ctx, r.c.store, "controller", r.id, nil, resolution); err != nil && !errors.Is(err, domain.ErrClosed) {
		r.log.ErrorContext(r.ctx, "close session ticket", "err", err)
	} else if err == nil {
		r.c.metrics.Closes.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool),
			telemetry.AttrKind.String(string(domain.KindSession)), telemetry.AttrResolution.String(resolution)))
	}
	if reason != "" {
		_, _ = store.AddComment(ctx, r.c.store, "controller", r.id, reason)
	}
	if resolution == resolutionCrashed {
		r.c.crashRelease(ctx, r.id)
	}
	r.c.endSession(ctx, r.c.config(), r.id, "session "+resolution)
}

type errSessionEnd struct {
	resolution, reason string
	// permanent marks a spawn error that will repeat (host.Permanent).
	permanent bool
}

func (e errSessionEnd) Error() string { return "session ended: " + e.resolution }

// session runs one host connection until it drops or the session ends.
func (r *runner) session() error {
	t, err := r.c.store.Get(r.ctx, r.id)
	if err != nil {
		return err
	}
	if t.Status == domain.StatusClosed {
		return errSessionEnd{resolution: t.Resolution}
	}
	fields, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return err
	}
	if end, ok := r.parkEnd(r.ctx, fields); ok {
		return end
	}
	if fields.Suspended && !session.HostAlive(r.dir) {
		return errSuspended
	}
	fresh := false
	if !session.HostAlive(r.dir) {
		r.clearRestart()
		if err := r.c.spawnHost(t, fields); err != nil {
			var se *host.SpawnError
			if errors.As(err, &se) {
				// The host ran and its agent setup failed. connect() saw
				// this before StartDetached reported it (#904); restart,
				// counting toward the crash limit, as then.
				return fmt.Errorf("spawn: %w", err)
			}
			return errSessionEnd{resolution: resolutionCrashed, reason: "spawn: " + err.Error(), permanent: host.Permanent(err)}
		}
		r.lifecycle("spawn")
		fresh = true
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

	gate := rpc.NewGate(rd)
	conn := acp.NewClientSideConnection(r.client(), nc, gate)
	// The ACP library logs without our ctx: name the session here.
	conn.SetLogger(rpc.QuietLogger(r.log.With("session", r.id, "pool", r.pool)))
	gate.Open()
	r.log.InfoContext(r.ctx, "connected to host", "host_pid", welcome.Pid, "agent_pid", welcome.AgentPid, "fresh", fresh, "busy", welcome.Busy)
	stale := !fresh && r.staleEnv(t, fields)
	if r.wantsRestart() && !welcome.Busy {
		return r.restart(nc)
	}
	if stale && !welcome.Busy && r.idle() {
		return r.refresh(nc)
	}

	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	// Stopping the controller closes the connection rather than cancelling
	// requests: a cancelled request makes the SDK send session/cancel, which
	// would end a turn that should keep running in the host.
	stopClose := context.AfterFunc(ctx, func() { _ = nc.Close() })
	defer stopClose()
	go func() {
		select {
		case <-conn.Done():
			cancel()
		case <-ctx.Done():
		}
	}()

	var init acp.InitializeResponse
	if welcome.Initialize != nil {
		if err := json.Unmarshal(welcome.Initialize, &init); err != nil {
			return err
		}
	} else {
		init, err = conn.Initialize(ctx, acp.InitializeRequest{
			ProtocolVersion: acp.ProtocolVersionNumber,
			ClientInfo:      &acp.Implementation{Name: "jobshop", Version: "1"},
		})
		if err != nil {
			// The agent died before answering (an OOM kill at startup is
			// final, not a restart): use the host's exit record.
			select {
			case <-conn.Done():
				if d := r.dropped(conn); errors.As(d, new(errSessionEnd)) {
					return d
				}
			default:
			}
			return fmt.Errorf("initialize: %w", err)
		}
	}

	if ai := init.AgentInfo; ai != nil && (ai.Name != fields.AgentName || ai.Version != fields.AgentVersion) {
		fields.AgentName, fields.AgentVersion = ai.Name, ai.Version
		if err := r.c.updateSessionFields(ctx, r.id, func(f *domain.SessionFields) {
			f.AgentName, f.AgentVersion = ai.Name, ai.Version
		}); err != nil {
			return err
		}
	}
	cwd := r.c.sessionCwd(t)
	r.setACPID(fields.ACPSession)
	switch {
	case fields.ACPSession == "":
		r.resetInjected()
		fields.Injected = nil
		ns, err := conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{}})
		if err != nil {
			return fmt.Errorf("session/new: %w", err)
		}
		fields.ACPSession = string(ns.SessionId)
		noteAdvertised(&fields, ns.ConfigOptions)
		r.setACPID(fields.ACPSession)
		if err := r.saveFields(fields); err != nil {
			return err
		}
	case fresh:
		r.setResumed()
		// acphost.Reopen decides between session/load and a new
		// conversation (#1271).
		initRaw := welcome.Initialize
		if initRaw == nil {
			if initRaw, err = json.Marshal(init); err != nil {
				return err
			}
		}
		if err := r.reopen(ctx, conn, initRaw, cwd, &fields); err != nil {
			return err
		}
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
	t, err := r.c.store.Get(r.ctx, r.id)
	if err != nil {
		return false
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return false
	}
	return r.staleEnv(t, f)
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
	r.mu.Lock()
	pid := r.agentPid
	r.mu.Unlock()
	exe, _ := r.c.hostExe()
	jobs := session.BackgroundJobs(pid, exe)
	if len(jobs) == 0 {
		r.jobsSince = time.Time{}
		return false
	}
	if r.jobsSince.IsZero() {
		r.jobsSince = r.c.now()
		r.log.InfoContext(ctx, "idle session kept open for background jobs", "jobs", jobs)
	}
	if r.c.since(r.jobsSince) < r.c.leaseDur() {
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
	select {
	case r.restartWake <- struct{}{}:
	default:
	}
	if now {
		select {
		case r.restartNow <- struct{}{}:
		default:
		}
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
	_ = nc.Close()
	r.c.stopHost(r.dir)
	return errRefresh
}

func (r *runner) crashCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, t := range r.crashes {
		if r.c.since(t) < crashWindow {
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
				return errSessionEnd{resolution: resolutionOOM, reason: fmt.Sprintf("memory limit: agent OOM killed (%s)", ex.Reason)}
			}
			return fmt.Errorf("host exited: %s (code %d %s)", ex.Reason, ex.ExitCode, ex.Signal)
		}
		return errors.New("host connection lost")
	default:
		return errors.New("session interrupted")
	}
}

func (r *runner) saveFields(f domain.SessionFields) error {
	// The runner's copy has a stale journal cursor; keep the stored one,
	// which only the shipper moves (#530). Prestart, ReadOnly and
	// Suspended belong to the controller's attention chats (#606). The
	// ticket count and the park (JOB-189) are the runner's and the
	// supervisor's, written as they happen.
	return r.c.updateSessionFields(context.WithoutCancel(r.ctx), r.id, func(cur *domain.SessionFields) {
		shipped := cur.ShippedSeq
		prestart, readOnly, suspended, ended := cur.Prestart, cur.ReadOnly, cur.Suspended, cur.Ended
		named, archived, name := cur.Named, cur.Archived, cur.DisplayName
		tickets, claimed, parked, resumed := cur.Tickets, cur.Claimed, cur.Parked, cur.Resumed
		injected := cur.Injected
		// Runner-owned and written as they change (JOB-196): the copy the
		// caller holds is older.
		backoff, delivered, claimAt := cur.BackoffUntil, cur.Delivered, cur.LastClaim
		seedDue, recoveryDue, systemDue := cur.SeedDue, cur.RecoveryDue, cur.SystemDue
		*cur = f
		cur.ShippedSeq = max(shipped, f.ShippedSeq)
		cur.Prestart, cur.ReadOnly, cur.Suspended, cur.Ended = prestart, readOnly, suspended, ended
		cur.Named, cur.Archived, cur.DisplayName = named, archived, name
		cur.Tickets, cur.Claimed, cur.Parked, cur.Resumed = tickets, claimed, parked, resumed
		// The prompt record is written by saveInjected as turns go out.
		cur.Injected = injected
		cur.BackoffUntil, cur.Delivered, cur.LastClaim = backoff, delivered, claimAt
		cur.SeedDue, cur.RecoveryDue, cur.SystemDue = seedDue, recoveryDue, systemDue
	})
}

// work claims and prompts tickets until the pool has none for idle_timeout.
// A stale host is refreshed after the first turn that leaves it idle.
func (r *runner) work(ctx context.Context, conn *acp.ClientSideConnection, nc net.Conn, stale bool) error {
	pool, havePool := r.c.config().Pools[r.pool]
	def := defaultIdle
	if pool.Chat() {
		def = defaultChatIdle
	}
	idle := config.Duration(pool.IdleTimeout, def)
	idleSince := r.c.now()
	for {
		// Taken before anything below reads the store (messages, then the
		// claim): work committed after it closes this channel, so the wait
		// at the end of the loop ends at once (JOB-197).
		wake := r.c.readyChan(r.pool)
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
			_ = nc.Close()
			r.c.stopHost(r.dir)
			return errRefresh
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
		if r.c.poolDrained(r.pool) && r.idle() {
			return errSessionEnd{resolution: resolutionDrained}
		}
		// A cordoned session (#281) finishes what it holds and claims
		// nothing new. Scale and drain cordons then end it; a manual one
		// keeps it open and out of rotation.
		cordon := r.c.sessionCordon(ctx, r.id)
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
				cordon = &domain.Cordon{Reason: domain.CordonTickets, By: "controller", At: r.c.now()}
			}
		}
		var cordonWork string
		if cordon != nil {
			cordonWork = r.c.cordonedWork(ctx, r.id)
		}
		if cordon != nil && cordonWork == "" && !r.holdForJobs(ctx) {
			switch cordon.Reason {
			case domain.CordonScale:
				return errSessionEnd{resolution: resolutionScaledDown}
			case domain.CordonDrain:
				return errSessionEnd{resolution: resolutionDrained}
			case domain.CordonTickets:
				return errSessionEnd{resolution: resolutionTicketLimit}
			}
		}
		var t domain.Ticket
		err := domain.ErrNoWork
		switch {
		case pool.Chat(): // chat sessions answer messages only
		case r.c.poolOutaged(r.pool):
			// A host outage (JOB-194) pauses claims; the session waits.
		case cordon != nil:
			if cordonWork != "" {
				t, _, err = r.c.store.Claim(ctx, cordonWork, r.id, r.c.leaseDur())
				if err != nil && ctx.Err() == nil {
					err = domain.ErrNoWork // closed or reassigned meanwhile; look again
				}
			}
		default:
			t, _, err = r.c.store.ClaimNext(ctx, r.c.claimNext(r.c.config(), r.pool, r.repo, store.ClaimNext{
				Project: r.project(), Pool: r.pool, Holder: r.id, Lease: r.c.leaseDur(),
			}))
		}
		switch {
		case errors.Is(err, domain.ErrNoWork):
			if r.delivered.After(idleSince) {
				idleSince = r.delivered
			}
			if havePool && r.c.since(idleSince) > idle {
				// A manually cordoned session stays for whoever cordoned
				// it; a warm pool keeps min_sessions (or the manual
				// target) open with no work.
				switch {
				case cordon != nil || r.c.keepWarm(ctx, r.pool) || r.holdForJobs(ctx) || r.c.poolOutaged(r.pool):
					idleSince = r.c.now()
				case r.prestarted():
					return r.suspend(nc)
				default:
					return errSessionEnd{resolution: resolutionIdle}
				}
			}
			select {
			case <-ctx.Done():
				return r.dropped(conn)
			case <-r.restartWake:
			case <-wake:
			case <-r.c.after(r.c.opt.Poll):
			}
			continue
		case err != nil:
			if ctx.Err() != nil {
				return r.dropped(conn)
			}
			return err
		}
		r.c.metrics.Claims.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool)))
		claimedAt := r.c.now()
		r.saveOwn("record claim time", func(f *domain.SessionFields) { f.LastClaim = &claimedAt })
		if pool.MaxTickets > 0 {
			r.markClaimed(ctx, t.ID)
		}
		r.setTurnTicket(t.ID)
		comments, err := store.Comments(ctx, r.c.store, t.ID)
		if err != nil {
			r.setTurnTicket("")
			return err
		}
		interrupted, err := r.interruptible(ctx, conn, slotprovider.Prompt(r.c.slotEnv(ctx, t))+r.ticketPrompt(t, comments))
		if err != nil {
			r.setTurnTicket("")
			return err
		}
		if r.wantsRestart() {
			// Keep the claim: the restarted host gets the ticket again.
			return r.restart(nc)
		}
		if interrupted {
			if err := r.deliver(ctx, conn); err != nil {
				return err
			}
		}
		r.afterTurn(ctx, conn, t.ID)
		if r.unclosed >= maxUnclosed {
			return errSessionEnd{resolution: resolutionStuck, reason: fmt.Sprintf("%d turns in a row ended without closing or releasing; %s", r.unclosed, r.turnEndReason())}
		}
		if stale && r.idle() {
			return r.refresh(nc)
		}
		idleSince = r.c.now()
	}
}

func (r *runner) project() string {
	if p, ok := r.c.config().Pools[r.pool]; ok {
		return p.Project
	}
	t, err := r.c.store.Get(r.ctx, r.id)
	if err != nil {
		return r.c.config().DefaultProject
	}
	return t.Project
}

// turn sends one prompt and waits for the agent to finish it.
func (r *runner) turn(ctx context.Context, conn *acp.ClientSideConnection, text string) error {
	presentation := r.promptPresentation
	r.promptPresentation = nil
	addContext := func(s string) {
		if presentation != nil {
			presentation.Context = strings.TrimSpace(presentation.Context + "\n\n" + s)
		}
	}
	timeout := config.Duration(r.c.config().Pools[r.pool].TurnTimeout, defaultTurn)
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stop := context.AfterFunc(tctx, func() {
		if ctx.Err() == nil { // turn timeout, not a lost connection
			_ = conn.Cancel(context.Background(), acp.CancelNotification{SessionId: r.acpID()})
		}
	})
	defer stop()
	if r.takeResumed() {
		text = recoveryNote + "\n\n" + text
		addContext(recoveryNote)
	}
	if seed := r.takeSeed(ctx); seed != "" {
		// No extra turn: the summary rides on the next prompt.
		text = seed + "\n\n" + host.SummaryEnd + "\n\n" + text
		addContext(seed)
	}
	// A rate limit is not a crash: keep the session and its claims (the
	// supervisor keeps heartbeating) and retry the same prompt later.
	wait := r.c.opt.Backoff
	var res acp.PromptResponse
	var err error
	// Counted once per turn, after rate-limit retries; a shutdown is not a
	// turn outcome.
	defer func() {
		if ctx.Err() != nil {
			return
		}
		reason := string(res.StopReason)
		if err != nil {
			reason = "error"
		}
		r.c.metrics.Turns.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(
			telemetry.AttrPool.String(r.pool), telemetry.AttrStopReason.String(reason)))
	}()
	r.mu.Lock()
	r.lastStop = ""
	r.mu.Unlock()
	r.traffic.Reset()
	r.turning.Store(true)
	defer r.turning.Store(false)
	turned := r.recordTurnStart(ctx)
	defer func() {
		stop := string(res.StopReason)
		if err != nil {
			stop = "error"
		}
		r.recordTurnEnd(ctx, turned, stop)
	}()
	defer func() {
		r.mu.Lock()
		r.lastStop = string(res.StopReason)
		if err != nil {
			r.lastStop = "error"
		}
		r.mu.Unlock()
	}()
	if c := r.takeContext(); c != "" {
		text = strings.TrimSpace(rpc.ContextOpen + "\n" + c + "\n" + rpc.ContextClose + "\n\n" + text)
	}
	busyRetries, netRetries := 0, 0
	attachments := r.promptAttachments
	r.promptAttachments = nil
	if presentation == nil {
		presentation = &rpc.PromptPresentation{Version: 1, Context: text}
	}
	meta := r.promptMeta()
	if meta == nil {
		meta = map[string]any{}
	}
	meta[rpc.MetaPresentation] = presentation
	replaced := false
	for {
		res, err = conn.Prompt(context.WithoutCancel(ctx), acp.PromptRequest{
			SessionId: r.acpID(),
			Prompt:    append([]acp.ContentBlock{acp.TextBlock(text)}, attachments...),
			Meta:      meta,
		})
		if err != nil && ctx.Err() == nil && session.UnknownSession(err) && !replaced {
			// The agent lost the conversation (a restart it did not
			// reload): continue in a new one on this host, keeping the
			// claims, instead of restarting the host into the same error.
			replaced = true
			r.log.WarnContext(ctx, "agent does not know the ACP session, starting a new conversation", "acp_session", r.acpID(), "err", err)
			r.lifecycle("acp_session_unknown")
			if err = r.replaceConversation(ctx, conn); err != nil {
				if ctx.Err() != nil {
					return r.dropped(conn)
				}
				return err
			}
			if seed := r.takeSeed(ctx); seed != "" {
				text = seed + "\n\n" + host.SummaryEnd + "\n\n" + text
				addContext(seed)
			}
			continue
		}
		if err != nil && ctx.Err() == nil && session.AgentBusy(err) && busyRetries < 3 {
			busyRetries++
			r.log.WarnContext(ctx, "agent still busy with an earlier prompt, cancelling it", "attempt", busyRetries, "err", err)
			_ = conn.Cancel(context.WithoutCancel(ctx), acp.CancelNotification{SessionId: r.acpID()})
			select {
			case <-ctx.Done():
				return r.dropped(conn)
			case <-r.c.after(r.c.opt.Backoff):
			}
			continue
		}
		if err != nil && ctx.Err() == nil && session.AgentBusy(err) {
			// Reconnecting keeps the same stuck agent (the crash loop seen
			// on gasserver); a new host starts a new agent and reloads the
			// conversation, and the claim survives for the next prompt.
			r.log.WarnContext(ctx, "agent stuck busy, respawning host", "host_pid", session.HostPid(r.dir))
			r.lifecycle("agent_stuck_busy")
			r.c.stopHost(r.dir)
			return errRefresh
		}
		if err == nil || ctx.Err() != nil {
			break
		}
		// A transport failure to the provider is the network, not the
		// agent (JOB-66): retry on the same host, bounded, so a short
		// outage does not burn the crash budget into quarantine.
		net := session.ProviderUnreachable(err) && netRetries < providerNetRetries
		if !net && (session.ProviderUnreachable(err) || !session.RateLimited(err)) {
			break
		}
		if net {
			netRetries++
			r.log.WarnContext(ctx, "provider unreachable, backing off", "attempt", netRetries, "wait", wait, "err", err)
		} else {
			r.log.WarnContext(ctx, "provider rate limited, backing off", "wait", wait, "err", err)
		}
		r.setBackoff(r.c.now().Add(wait))
		select {
		case <-ctx.Done():
			r.setBackoff(time.Time{})
			return r.dropped(conn)
		case <-r.c.after(wait):
		}
		wait = min(wait*2, 15*r.c.opt.Backoff)
	}
	r.setBackoff(time.Time{})
	if err != nil {
		if ctx.Err() != nil {
			return r.dropped(conn)
		}
		return fmt.Errorf("session/prompt: %w", err)
	}
	r.log.InfoContext(ctx, "turn finished", "stop_reason", res.StopReason)
	return nil
}

// afterTurn makes sure a ticket does not stay claimed by a session that has
// stopped working on it. One reminder, then release with a deferral so a
// confused agent cannot spin on the same ticket.
func (r *runner) afterTurn(ctx context.Context, conn *acp.ClientSideConnection, ticketID string) {
	defer r.setTurnTicket("")
	r.indexJournal(ctx, ticketID)
	held, err := r.promptable(ctx)
	if err != nil {
		return
	}
	if len(held) == 0 {
		r.unclosed = 0
		return
	}
	if ticketID != "" {
		if err := r.turn(ctx, conn, unclosedReminder(ids(held))); err != nil {
			return
		}
		if held, err = r.promptable(ctx); err != nil {
			return
		}
	}
	for _, t := range held {
		cl := store.Claim{TicketID: t.ID, Holder: r.id, Fence: t.Fence}
		until := r.c.now().Add(unclosedDeferral)
		// Agents end turns to wait (a harness that backgrounds a long CI
		// watch, #241); the first such release of a ticket is a deferral,
		// not a failed attempt. A repeat counts, so a ticket no agent
		// finishes still reaches its retry limit.
		repeat := r.releasedUnclosedBefore(ctx, t.ID)
		// A step left unclosed during a host outage is not a failed
		// attempt either (JOB-194).
		if _, outage := r.c.outageHold(t); outage {
			repeat = false
		}
		release := until
		if repeat {
			release = time.Time{}
		}
		if _, err := r.c.store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: unclosedReason, Until: release}); err != nil {
			continue
		}
		r.unclosed++
		if repeat {
			_, _ = r.c.store.Update(ctx, "controller", t.ID, store.Update{DeferUntil: &until})
		}
		r.log.WarnContext(ctx, "released unclosed ticket", "ticket", t.ID, "failure", repeat)
		r.c.stepEvent(ctx, r.c.config(), t)
	}
}

// promptable lists the in-progress tickets the session holds, except
// those deferred into the future (#664): ClaimNext never prompts the
// session with one, so a turn cannot be expected to close it. Without
// this, a ticket claimed for the session by id while a turn was ending
// got the unclosed reminder and the agent closed it.
func (r *runner) promptable(ctx context.Context) ([]domain.Ticket, error) {
	held, err := r.c.store.List(ctx, store.Filter{Holder: r.id, Status: domain.StatusInProgress})
	if err != nil {
		return nil, err
	}
	now := r.c.now()
	return slices.DeleteFunc(held, func(t domain.Ticket) bool { return t.DeferUntil.After(now) }), nil
}

const unclosedReason = "agent turn ended without closing or releasing"

// unclosedReminder is the prompt after a turn ends holding tickets. The
// sessions in #301 ended turns "waiting for the wake" of a backgrounded
// command; no wake prompt reaches an ACP session, so say so.
func unclosedReminder(held string) string {
	return "You still hold " + held + " and your turn ended. Nothing will wake you: " +
		"a background task's wake or notification does not start a new turn in this session, " +
		"and the next time a turn ends holding the ticket it is released and the session ends. " +
		"Do one of these now, in this turn: run `jobshop close` if the work is done; " +
		"keep waiting in the foreground with short commands (`sleep 60; gh pr checks <n>`) until it finishes; " +
		"or `jobshop release --until <duration> -r \"<what you wait for>\"` for a long wait; " +
		"or `jobshop release -r \"<why>\"` if you cannot finish it."
}

// turnEndReason describes how the last turn ended, for the stuck reason.
func (r *runner) turnEndReason() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	said := strings.Join(strings.Fields(r.traffic.Said()), " ")
	if n := len(said); n > 200 {
		said = "..." + said[n-200:]
	}
	stop := r.lastStop
	if stop == "" {
		stop = "unknown"
	}
	if said == "" {
		return "last turn stop_reason " + stop
	}
	return fmt.Sprintf("last turn stop_reason %s, agent said: %q", stop, said)
}

// releasedUnclosedBefore reports whether the controller already released
// id for an unclosed turn.
func (r *runner) releasedUnclosedBefore(ctx context.Context, id string) bool {
	hist, err := store.History(ctx, r.c.store, id)
	if err != nil {
		return false
	}
	for _, h := range hist {
		if h.Op == "release" && strings.Contains(string(h.Diff), unclosedReason) {
			return true
		}
	}
	return false
}

func ids(ts []domain.Ticket) string {
	s := make([]string, len(ts))
	for i, t := range ts {
		s[i] = t.ID
	}
	return strings.Join(s, ", ")
}

func (r *runner) ticketPrompt(t domain.Ticket, comments []domain.Comment) string {
	parts := r.c.assemble(r.ctx, r.turnSpec(turnTicket, &t, true), PromptPart{Source: "ticket", Text: ticketPromptText("", t, comments)})
	return r.useParts(parts)
}

// turnSpec describes this session's next turn. It takes the pending
// system flag: system rules go out once per host.
func (r *runner) turnSpec(kind string, t *domain.Ticket, poolPrompt bool) turnSpec {
	r.mu.Lock()
	sys := r.systemDue
	r.systemDue = false
	r.mu.Unlock()
	if sys {
		r.saveOwn("clear system rules due", func(f *domain.SessionFields) { f.SystemDue = false })
	}
	return turnSpec{
		session: r.id, pool: r.pool, agent: r.agent, project: r.projectName,
		kind: kind, ticket: t, system: sys, poolPrompt: poolPrompt,
	}
}

// useParts drops rule parts the conversation already holds (#397),
// records which rules the prompt carries and returns its text.
func (r *runner) useParts(parts []PromptPart) string {
	return joinParts(r.useSend(parts))
}

// setContext queues a prompt block for the model only; the next turn
// sends it ahead of its visible text.
func (r *runner) setContext(s string) {
	r.mu.Lock()
	r.context = s
	r.mu.Unlock()
}

func (r *runner) takeContext() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.context
	r.context = ""
	return s
}

// useSend is useParts returning the parts to send.
func (r *runner) useSend(parts []PromptPart) []PromptPart {
	r.mu.Lock()
	send, all, next := dedupe(r.c.config(), r.injected, parts)
	changed := !maps.Equal(next, r.injected)
	r.injected = next
	r.mu.Unlock()
	if changed {
		r.saveInjected(next)
	}
	r.c.recordInjected(r.pool, all)
	parts = send
	names := ruleNames(parts)
	r.setTurnRules(names)
	if len(names) > 0 {
		r.log.InfoContext(r.ctx, "prompt rules applied", "rules", strings.Join(names, ","))
	}
	return parts
}

// Recent comments in a ticket prompt: a routed-back ticket's finding lives
// in a comment, and an agent that only sees the body redoes the work or
// stalls (#67, #70).
const (
	promptComments    = 3
	promptCommentSize = 2000
)

func ticketPromptText(poolPrompt string, t domain.Ticket, comments []domain.Comment) string {
	var b strings.Builder
	if p := poolPrompt; p != "" {
		b.WriteString(strings.TrimSpace(p))
		b.WriteString("\n\n")
	}
	fmt.Fprintf(&b, "You have claimed Jobshop ticket %s.\n\n# %s\n\n", t.ID, t.Title)
	if t.Body != "" {
		b.WriteString(t.Body)
		b.WriteString("\n\n")
	}
	// A reviewer's findings (JOB-98) go in the prompt itself, not only in
	// a comment on the reviewer's ticket.
	b.WriteString(changesPrompt(t))
	if len(comments) > 0 {
		b.WriteString("# Recent comments\n\n")
		for _, c := range comments[max(0, len(comments)-promptComments):] {
			body := c.Body
			if len(body) > promptCommentSize {
				body = strings.ToValidUTF8(body[:promptCommentSize], "") + " [truncated]"
			}
			fmt.Fprintf(&b, "[%s] %s:\n%s\n\n", c.CreatedAt.UTC().Format(time.RFC3339), c.Author, body)
		}
		b.WriteString("If the latest comment is a refinery finding, address it, push, and hand the ticket back to refinery.\n\n")
	}
	b.WriteString(`The jobshop CLI is on your PATH and acts as your session; with no id it uses your current ticket.
- jobshop ticket show                       ticket details, comments and history
- jobshop comment "<text>"                  record progress or findings
- jobshop close                             when the work is done (-r failed if it cannot be done)
- jobshop release -r "<why>"                hand the ticket back without finishing it
- jobshop release --until <2h|RFC3339> -r "<why>"   not workable yet; deferred, not a failure
- jobshop wait add <cond>... --any --resume -r "<why>"   park until outside state holds (CI: github.checks); not a failure
- jobshop ticket create "<title>" -b "<body>"   file follow-up work
Close, release or set a wait before you end your turn. Ending a turn while
you hold it releases it, and a repeat counts as a failed attempt. To wait
on CI, use ` + "`jobshop wait add 'github.checks:...'`" + ` and end the turn: it
resumes here when CI finishes (#555). For a short wait with no condition
(a rebase), stay in the turn: a background task's wake does not start a
new turn here. For a timed wait, ` + "`jobshop release --until <duration>`" + `.
Never release, hand off or end the turn while your own background
commands (tests, lint, builds) still run: a released session may be
ended and its process tree and worktree removed. Wait for them in the
turn, and push work-in-progress commits before any release (release
refuses with unpushed commits unless --force).`)
	return b.String()
}

// sessionCwd is where the agent works: the session worktree or pool dir.
func (c *Controller) sessionCwd(t domain.Ticket) string { return c.sessionCwdIn(c.config(), t) }

// sessionCwdIn is sessionCwd under cfg.
func (c *Controller) sessionCwdIn(cfg *config.Config, t domain.Ticket) string {
	p, ok := cfg.Pools[t.Pool]
	if ok && p.Repo != "" {
		return filepath.Join(c.root.SessionDir(t.ID), "work")
	}
	if ok {
		return p.Dir
	}
	return c.root.SessionDir(t.ID)
}

// hostSpec builds the spec a new host for t would get. EnvHash also covers
// the env the host inherits from this controller, so a deploy that changes
// either is noticed when a live host is adopted.
func (c *Controller) hostSpec(t domain.Ticket, f domain.SessionFields) (session.Spec, string, error) {
	agent, ok := c.config().Agents[f.Agent]
	if !ok {
		return session.Spec{}, "", fmt.Errorf("unknown agent %q", f.Agent)
	}
	exe, err := c.hostExe()
	if err != nil {
		return session.Spec{}, "", err
	}
	dir := c.root.SessionDir(t.ID)
	env := []string{
		"JOBSHOP_SOCKET=" + c.socketPath(t.ID),
		"JOBSHOP_SESSION=" + t.ID,
		"PATH=" + filepath.Dir(exe) + string(os.PathListSeparator) + os.Getenv("PATH"),
		// Agents may run tools in a login shell (jcode does after a resume:
		// `bash -lc`). On NixOS /etc/profile then sources set-environment,
		// which overwrites PATH with the system one, so jobshop and gh
		// vanish (#253). This marker makes it skip that and keep ours.
		"__NIXOS_SET_ENVIRONMENT_DONE=1",
	}
	for k, v := range agent.Env {
		env = append(env, k+"="+v)
	}
	if f.TraceParent != "" {
		// The agent's `jobshop` calls join the session's trace.
		env = append(env, "JOBSHOP_TRACEPARENT="+f.TraceParent)
	}
	// ${SESSION_DIR} lets an agent keep per-session state, e.g.
	// `jcode acp --socket ${SESSION_DIR}/jcode.sock` for a private daemon
	// whose tool shells inherit this env.
	args := make([]string, len(agent.Args))
	for i, a := range agent.Args {
		args[i] = strings.ReplaceAll(a, "${SESSION_DIR}", dir)
	}
	// The sandbox config is hashed with the env, so a reload that changes
	// it refreshes idle sessions like an env change (#262).
	spec := session.Spec{Spec: host.Spec{
		Protocol: host.Protocol, Session: t.ID, Command: agent.Command, Args: args,
		Env: env, EnvHash: envHash(hostInheritedEnv(), slices.Concat(env, c.sandboxKey(t.Pool), c.isolationKey(t.Pool))), Dir: c.sessionCwd(t),
		LeaseMS: hostLease.Milliseconds(),
	}}
	return spec, exe, nil
}

// hostInheritedEnv is the controller env a spawned host starts with.
func hostInheritedEnv() []string {
	// systemd sets these per service start; hashing them would refresh
	// every session on each controller restart.
	return withoutEnv(os.Environ(), "JOBSHOP_ROOT", "JOBSHOP_SOCKET",
		"INVOCATION_ID", "JOURNAL_STREAM", "SYSTEMD_EXEC_PID", "MEMORY_PRESSURE_WATCH", "MEMORY_PRESSURE_WRITE")
}

// envHash hashes the agent's final env (inherited, overridden by env),
// sorted so agent.Env map order does not matter.
func envHash(inherited, env []string) string {
	m := map[string]string{}
	for _, kv := range append(slices.Clone(inherited), env...) {
		k, v, _ := strings.Cut(kv, "=")
		m[k] = v
	}
	h := sha256.New()
	for _, k := range slices.Sorted(maps.Keys(m)) {
		_, _ = fmt.Fprintf(h, "%s=%s\x00", k, m[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// spawnHost prepares the session directory and starts a detached host.
func (c *Controller) spawnHost(t domain.Ticket, f domain.SessionFields) error {
	spec, exe, err := c.hostSpec(t, f)
	if err != nil {
		return err
	}
	dir := c.root.SessionDir(t.ID)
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
	if spec.Sandbox, err = c.sandboxFor(t, exe, spec.Dir, home); err != nil {
		return err
	}
	if err := c.checkSandboxDNS(t.Pool, spec.Sandbox); err != nil {
		return err
	}
	if home != "" {
		// Sandboxed, "~/" binds land at the controller's HOME path, so
		// HOME stays that path; unsandboxed it is the mapped home itself.
		h := home
		if spec.Sandbox != nil {
			h, _ = os.UserHomeDir()
		}
		if h != "" {
			spec.Env = append(spec.Env, "HOME="+h)
		}
	}
	if err := c.applyIsolation(&spec.Spec, t.Pool); err != nil {
		return err
	}
	if u := c.config().IsolationFor(t.Pool).User; u != nil && u.Slots() > 0 {
		if err := sandbox.RestrictSession(spec.User, spec.Dir, *u, f.Slot, dir); err != nil {
			return err
		}
	} else if u := spec.User; u != nil && len(u.Groups) > 0 {
		// The mapped user reaches cli.sock and writes the worktree through
		// the first shared group, so the controller and refinery can still
		// read and remove what it leaves.
		if err := sandbox.ShareDir(dir, u.Groups[0], false); err != nil {
			return host.Permanentf("isolation: share session dir: %w", err)
		}
		if err := sandbox.ShareDir(spec.Dir, u.Groups[0], true); err != nil {
			return host.Permanentf("isolation: share worktree: %w", err)
		}
	}
	if home != "" {
		if err := c.checkMappedAccess(spec.Spec, f.Slot, t.Pool); err != nil {
			return err
		}
	}
	// A worktree was just made; any other cwd must already exist. The
	// host dir check rejects a session whose acp.sock would pass the unix
	// socket path limit before the host starts and fails at bind (acphost#79).
	if err := host.CheckSpawn(spec.Spec, worktree, host.WithHostDir(dir)); err != nil {
		return err
	}
	if err := session.ProbeShell(spec.Spec, hostInheritedEnv(), c.opt.ShellProbe); err != nil {
		return err
	}
	if err := session.Write(dir, spec); err != nil {
		return err
	}
	// The previous host's exit record would make connect() report this
	// host as exited before it has taken the lock.
	_ = os.Remove(filepath.Join(dir, host.ExitFile))
	if c.opt.Hosts != nil {
		if err := c.opt.Hosts.Start(dir); err != nil {
			return err
		}
		c.log.Info("spawned host", "session", t.ID, "in_process", true, "agent", f.Agent)
		return nil
	}
	d, err := c.startDetachedHost(t.ID, dir)
	if err != nil {
		return err
	}
	c.log.Info("spawned host", "session", t.ID, "pid", d.Pid, "agent", f.Agent)
	return nil
}

func (c *Controller) hostExe() (string, error) {
	if c.opt.HostExe != "" {
		return c.opt.HostExe, nil
	}
	// The host runs the exact build of this controller even if the release
	// symlink moves later.
	return os.Readlink("/proc/self/exe")
}

func withoutEnv(env []string, keys ...string) []string {
	out := env[:0:0]
	for _, kv := range env {
		drop := false
		for _, k := range keys {
			if strings.HasPrefix(kv, k+"=") {
				drop = true
			}
		}
		if !drop {
			out = append(out, kv)
		}
	}
	return out
}

// ensureWorktree makes the session's worktree of the pool repo. It reports
// whether the pool uses a worktree. A missing repo, or a ref or path git
// rejects, is a permanent error (#146).
func (c *Controller) ensureWorktree(t domain.Ticket, cwd string) (bool, error) {
	repo, ref := c.sessionCheckout(c.config(), t)
	if repo == "" {
		return false, nil
	}
	return true, c.addWorktree(repo, ref, cwd, "jobshop session "+t.ID, "pool "+t.Pool)
}

// sessionCheckout is the git checkout and ref session t takes its
// worktree from: the pool's Repos entry for the session's repo key
// (JOB-207), else the pool's repo. "" when the pool has no repo.
func (c *Controller) sessionCheckout(cfg *config.Config, t domain.Ticket) (repo, ref string) {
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

// claimNext narrows a pool queue claim to the session's repo key on a
// pool keyed by repo (JOB-207): a keyed session takes only its repo's
// tickets, a default session every other repo's.
func (c *Controller) claimNext(cfg *config.Config, pool, repo string, req store.ClaimNext) store.ClaimNext {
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

// sessionRepo is a session's pool repo key (SessionFields.Repo), ""
// when it has none or is not a session.
func (c *Controller) sessionRepo(ctx context.Context, id string) string {
	t, err := c.store.Get(ctx, id)
	if err != nil || t.Kind != domain.KindSession {
		return ""
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return ""
	}
	return f.Repo
}

// addWorktree makes a locked, detached worktree of repo at ref (default
// HEAD) in cwd unless cwd exists. what names the owner in errors.
func (c *Controller) addWorktree(repo, ref, cwd, reason, what string) error {
	c.gitMu.Lock()
	defer c.gitMu.Unlock()
	if _, err := os.Stat(cwd); err == nil {
		return nil
	}
	if st, err := os.Stat(repo); err != nil {
		return host.Permanentf("%s repo %s: %w", what, repo, err)
	} else if !st.IsDir() {
		return host.Permanentf("%s repo %s is not a directory", what, repo)
	}
	if ref == "" {
		ref = "HEAD"
	}
	// Start from the latest remote state; a failed fetch (offline, no
	// remote) still allows a worktree from what is there.
	if out, err := exec.Command("git", "-C", repo, "fetch", "--quiet", "--prune").CombinedOutput(); err != nil {
		c.log.Warn("git fetch", "repo", repo, "err", err, "out", strings.TrimSpace(string(out)))
	}
	// A worktree deleted without git (rm -rf) stays registered and makes
	// `worktree add` refuse the same path. It is locked (below) and prune
	// skips locked entries, so unlock it first.
	_ = exec.Command("git", "-C", repo, "worktree", "unlock", cwd).Run()
	if out, err := exec.Command("git", "-C", repo, "worktree", "prune").CombinedOutput(); err != nil {
		c.log.Warn("git worktree prune", "repo", repo, "err", err, "out", strings.TrimSpace(string(out)))
	}
	out, err := exec.Command("git", "-C", repo, "worktree", "add", "--detach",
		"--lock", "--reason", reason, cwd, ref).CombinedOutput()
	if err != nil {
		err = fmt.Errorf("git worktree add: %w: %s", err, strings.TrimSpace(string(out)))
		if worktreeAddPermanent(string(out)) {
			err = &host.PermanentError{Err: err}
		}
		return err
	}
	return nil
}

// worktreeAddPermanent matches git's messages for a repo or ref that is
// not there; lock and transient I/O failures are not matched.
func worktreeAddPermanent(out string) bool {
	for _, s := range []string{"not a git repository", "invalid reference", "not a valid object name", "Permission denied", "No such file or directory"} {
		if strings.Contains(out, s) {
			return true
		}
	}
	return false
}

// removeWorktree deletes a session's worktree. caller names the code path
// in the log (#154). The routine removal of a closed session logs at Info;
// the refusal and a failed remove stay Warn. It refuses while the ticket is
// open or the host is alive: a live session's worktree must never go.
func (c *Controller) removeWorktree(cfg *config.Config, t domain.Ticket, caller string) {
	repo, _ := c.sessionCheckout(cfg, t)
	if repo == "" {
		return
	}
	cwd := c.sessionCwdIn(cfg, t)
	if _, err := os.Stat(cwd); err != nil {
		return
	}
	if t.Status != domain.StatusClosed || session.HostAlive(c.root.SessionDir(t.ID)) {
		c.log.Warn("refusing to remove worktree of live session", "session", t.ID, "caller", caller,
			"status", t.Status, "cwd", cwd)
		return
	}
	c.log.Info("removing session worktree", "session", t.ID, "caller", caller, "cwd", cwd)
	c.gitMu.Lock()
	defer c.gitMu.Unlock()
	// The worktree is locked so outside `git worktree remove` (gh pr merge
	// removing the worktree of a deleted branch) fails; two --force
	// override the lock.
	if out, err := exec.Command("git", "-C", repo, "worktree", "remove", "--force", "--force", cwd).CombinedOutput(); err != nil {
		c.log.Warn("git worktree remove", "session", t.ID, "err", err, "out", strings.TrimSpace(string(out)))
	}
}

// supervise runs once per tick: heartbeats claims held by live sessions and
// starts sessions for pools with waiting work.
func (c *Controller) supervise(ctx context.Context, cfg *config.Config, lease time.Duration) {
	// One read of every in-progress ticket serves the heartbeats, the
	// gauges and the scale plan: N sessions cost one query (JOB-197).
	inProgress, listErr := c.inProgress(ctx)
	var held map[string]bool
	if listErr == nil {
		held = holdersOf(inProgress)
		if held == nil {
			held = map[string]bool{}
		}
		live := map[string]bool{}
		for _, id := range c.liveRunners() {
			live[id] = true
		}
		for _, t := range inProgress {
			if !live[t.Holder] {
				continue
			}
			cl := store.Claim{TicketID: t.ID, Holder: t.Holder, Fence: t.Fence}
			if _, err := c.store.Heartbeat(ctx, cl, lease); err != nil && !errors.Is(err, domain.ErrNotHolder) {
				c.log.WarnContext(ctx, "heartbeat", "ticket", t.ID, "err", err)
			}
		}
	}
	if c.metricsServing {
		c.recordGauges(ctx, cfg, held)
	}
	if c.draining() {
		return
	}
	// Without the held set the plan would see every session idle and
	// scale a busy pool down: skip the pass, the next one retries.
	if listErr != nil {
		return
	}
	c.reconcile(ctx, cfg, held)
}

// recordGauges sets the session and ready-ticket gauges for each pool.
// Session state is backoff, working (holds a ticket) or idle. held is the
// holders of the in-progress tickets; nil skips the session gauges.
func (c *Controller) recordGauges(ctx context.Context, cfg *config.Config, held map[string]bool) {
	backoff := map[string]bool{}
	c.mu.Lock()
	for id, r := range c.runners {
		if !r.backoff().IsZero() {
			backoff[id] = true
		}
	}
	c.mu.Unlock()
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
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

// backingOffPools returns pools with a session waiting out a rate limit.
func (c *Controller) backingOffPools() map[string]bool {
	c.mu.Lock()
	rs := make([]*runner, 0, len(c.runners))
	for _, r := range c.runners {
		rs = append(rs, r)
	}
	c.mu.Unlock()
	out := map[string]bool{}
	for _, r := range rs {
		if !r.backoff().IsZero() {
			out[r.pool] = true
		}
	}
	return out
}

func (c *Controller) draining() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.drain
}

// sessionTrace starts the trace a new session's lifecycle spans and its
// agent's CLI calls join, returning its traceparent. The root span ends at
// once: a span open for the whole session would be lost on restart.
func (c *Controller) sessionTrace(ctx context.Context, project, pool, agent string) string {
	ctx, span := c.tracer.Start(trace.ContextWithSpanContext(ctx, trace.SpanContext{}), "session",
		trace.WithNewRoot(), trace.WithAttributes(telemetry.AttrProject.String(project),
			telemetry.AttrPool.String(pool), attribute.String("jobshop.agent", agent)))
	defer span.End()
	return telemetry.TraceParent(ctx)
}

// lifecycle records one session lifecycle event (spawn, adopt, restart,
// end) as a span in the session's trace.
func (r *runner) lifecycle(event string, attrs ...attribute.KeyValue) {
	ctx := telemetry.WithTraceParent(r.ctx, r.traceParent)
	r.mu.Lock()
	model, effort := r.model, r.effort
	r.mu.Unlock()
	_, span := r.c.tracer.Start(ctx, "session "+event, trace.WithAttributes(append(attrs,
		telemetry.AttrSession.String(r.id), telemetry.AttrPool.String(r.pool),
		telemetry.AttrModel.String(model), telemetry.AttrEffort.String(effort))...))
	span.End()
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
	c.slotMu.Lock()
	slot, err := c.sessionSlot(ctx, cfg, pool)
	if err != nil {
		c.slotMu.Unlock()
		return domain.Ticket{}, err
	}
	if displayName == "" {
		displayName = cfg.Pools[pool].DisplayName
	}
	fields, err := json.Marshal(domain.SessionFields{Agent: agent, Repo: repo, Key: key, DisplayName: displayName, TraceParent: c.sessionTrace(ctx, project, pool, agent), Slot: slot})
	if err != nil {
		c.slotMu.Unlock()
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

	c.slotMu.Unlock()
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
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return
	}
	if _, ok := cfg.Agents[f.Agent]; ok {
		c.startRunner(t)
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
			return r.c.isReadOnly(r.id) && !conversation.ReadOnlyTool(kind)
		},
	}
}
