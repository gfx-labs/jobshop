package control

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	resolutionCrashed = sessionmanager.Crashed
	resolutionStuck   = sessionrun.Stuck
	promptCommentSize = sessionrun.PromptCommentSize
)

// sessions binds the controller lifetime, shared supervisor and pool policies.
func (c *Controller) sessions() *sessionmanager.Manager {
	return c.services.sessions.get(func() *sessionmanager.Manager { return newSessionManager(c) })
}

// Construct once. Only the long-lived drivers use live config callbacks;
// synchronous tick work receives the config and lease from that pass.
func newSessionManager(c *Controller) *sessionmanager.Manager {
	return &sessionmanager.Manager{
		Super: c.super, Store: c.store, Root: c.root,
		Context: c.ctx, Go: c.wg.Go, Config: c.config, LeaseDur: c.leaseDur,
		Clock: c.clk(), Log: c.log, Tracer: c.tracer, Metrics: c.metrics,
		Options: sessionmanager.Options{
			HostExe: c.opt.HostExe, Hosts: c.opt.Hosts, ShellProbe: c.opt.ShellProbe,
			Poll: c.opt.Poll, MessagePoll: c.opt.MessagePoll, Backoff: c.opt.Backoff, RestartDelay: c.opt.RestartDelay,
		},
		GitMu: &c.gitMu, Cgroups: &c.cgroups, DNS: &c.dnsChecks,
		IsolationKey: c.isolationKey, ApplyIsolation: c.applyIsolation, RunRuleCommand: c.runRuleCommand,
		HostAlive: c.probeSessionHost, SocketPath: c.socketPath, OpenSession: c.openSession, CloseSession: c.closeSession,
		Scheduler: &c.sched, Outages: &c.outages, KeepWarm: c.keepWarm, SlotEnv: c.slotEnv,
		PoolCrashed: c.poolCrashed, QuarantinePool: c.quarantinePool, CrashRelease: c.crashRelease,
		CountClose: c.countClose, StepEvent: c.stepEvent, StepEvents: c.stepEvents, ScaleEvent: c.scaleEvent,
		Publish: c.events.Publish, RecordCgroupMetrics: c.recordCgroupMetrics, RecordInboxGauges: func(ctx context.Context, cfg *config.Config) { c.tickets().RecordInboxGauges(ctx, cfg) },
		AnswerDelivered: c.answerDelivered, RecordAttentionSummary: c.recordAttentionSummary,
	}
}

func (c *Controller) supervise(ctx context.Context, cfg *config.Config, lease time.Duration) {
	held := c.sessions().Supervise(ctx, cfg, lease, c.metricsServing)
	if !c.draining.Load() && held != nil {
		c.reconcile(ctx, cfg, held)
	}
}

func (c *Controller) stopAll() {
	c.draining.Store(true)
	c.sessions().StopAll()
	c.cancel()
}

func (c *Controller) scanSessions(ctx context.Context) {
	c.sessions().ScanSessions(ctx, c.slowScan(), c.scanHook)
}
func (c *Controller) sessionScanner() sessionrun.Scanner { return c.sessions().SessionScanner() }
func (c *Controller) pruneSessions(ctx context.Context, cfg *config.Config) {
	c.sessions().PruneSessions(ctx, cfg)
}

func (c *Controller) reapOrphans(ctx context.Context, open []domain.Ticket) {
	c.sessions().ReapOrphans(ctx, open)
}

func (c *Controller) newSession(ctx context.Context, cfg *config.Config, actor, project, pool, agent, key, title, displayName, repo string) (domain.Ticket, error) {
	return c.sessions().NewSession(ctx, cfg, actor, project, pool, agent, key, title, displayName, repo)
}

func (c *Controller) startRunner(cfg *config.Config, t domain.Ticket, f domain.SessionFields) {
	c.sessions().StartRunner(cfg, t, f)
}
func (c *Controller) drive(cfg *config.Config, t domain.Ticket) { c.sessions().Drive(cfg, t) }
func (c *Controller) stopRunner(id string)                      { c.sessions().StopRunner(id) }
func (c *Controller) loadSession(ctx context.Context, id string) (domain.Ticket, domain.SessionFields, error) {
	return c.sessions().LoadSession(ctx, id)
}

func (c *Controller) updateSessionFields(ctx context.Context, id string, fn func(*domain.SessionFields)) error {
	return c.sessions().UpdateSessionFields(ctx, id, fn)
}

func (c *Controller) sessionRepo(ctx context.Context, id string) string {
	return c.sessions().SessionRepo(ctx, id)
}

func (c *Controller) claimNext(cfg *config.Config, pool, repo string, req store.ClaimNext) store.ClaimNext {
	return sessionmanager.ClaimNext(cfg, pool, repo, req)
}

func (c *Controller) addWorktree(repo, ref, cwd, reason, what string) error {
	return c.sessions().AddWorktree(repo, ref, cwd, reason, what)
}

func (c *Controller) removeWorktree(cfg *config.Config, t domain.Ticket, caller string) {
	c.sessions().RemoveWorktree(cfg, t, caller)
}

func (c *Controller) mappedUser(pool string, slot *int) (int, []int, bool, error) {
	return c.sessions().MappedUser(pool, slot)
}

func (c *Controller) mappedHomeDir(pool string, slot *int) string {
	return c.sessions().MappedHomeDir(pool, slot)
}

func (c *Controller) hostSpec(t domain.Ticket, f domain.SessionFields) (session.Spec, string, error) {
	return c.sessions().HostSpec(t, f)
}
func (c *Controller) hostExe() (string, error) { return c.sessions().HostExe() }
func (c *Controller) stopHost(dir string)      { c.sessions().StopHost(dir) }

// grantSessionClose lets a pool close sessions in its project.
const grantSessionClose = "session-close"

func (c *Controller) sessionCloseRPC(ctx context.Context, sc scope, p rpc.SessionCloseParams) (any, error) {
	if err := c.requireGrant(sc, grantSessionClose, "session close"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if p.ID == sc.session {
		// stopRunner would wait for the turn that is making this call.
		return nil, fmt.Errorf("%w: a session cannot close itself; close or release its ticket instead", domain.ErrInvalid)
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindSession {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	if !sc.admin && t.Project != sc.project {
		return nil, forbidden("session %s is not in project %s", p.ID, sc.project)
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: session %s", domain.ErrClosed, p.ID)
	}
	return c.sessions().Close(ctx, sc.actor, p)
}

// sessionConfigRPC sets or resets a session's option override; the
// runner applies it between turns.
func (c *Controller) sessionConfigRPC(ctx context.Context, sc scope, p rpc.SessionConfigParams) (any, error) {
	if err := c.requireGrant(sc, "session-config", "session config"); err != nil {
		return nil, err
	}
	if _, err := c.openSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	if err := c.sessions().Configure(ctx, sc.actor, p); err != nil {
		return nil, err
	}
	return c.sessionInfo(ctx, p.ID)
}

// maxDisplayName caps a session display name, in runes.
const maxDisplayName = 120

// sessionRenameRPC sets a session's display name (#626). A session may
// always rename itself; another session needs admin or the
// session-rename grant.
func (c *Controller) sessionRenameRPC(ctx context.Context, sc scope, p rpc.SessionRenameParams) (any, error) {
	if p.ID == "" {
		p.ID = sc.session
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if p.ID != sc.session {
		if err := c.requireGrant(sc, "session-rename", "session rename of another session"); err != nil {
			return nil, err
		}
	}
	name := strings.Join(strings.Fields(p.Name), " ")
	if utf8.RuneCountInString(name) > maxDisplayName {
		return nil, fmt.Errorf("%w: name is longer than %d characters", domain.ErrInvalid, maxDisplayName)
	}
	if _, err := c.openSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	if err := c.setDisplayName(ctx, sc.actor, p.ID, name); err != nil {
		return nil, err
	}
	return c.sessionInfo(ctx, p.ID)
}

// setDisplayName writes the name with a revision check, so a concurrent
// fields write by the runner is not lost.
func (c *Controller) setDisplayName(ctx context.Context, actor, id, name string) error {
	return c.sessions().SetDisplayName(ctx, actor, id, name)
}

// slowScan is the scan length that gets a log line: the slow tick
// threshold.
func (c *Controller) slowScan() time.Duration {
	if c.probe != nil {
		return c.probe.Threshold
	}
	return tickprobe.DefaultThreshold
}

func (c *Controller) probeSessionHost(dir string) bool {
	if c.hostAlive != nil {
		return c.hostAlive(dir)
	}
	return session.HostAlive(dir)
}

// PromptPart preserves the public prompt format.
type PromptPart = sessionrun.PromptPart

// RuleEvent preserves the public command format.
type RuleEvent = sessionrun.RuleEvent

// Rule commands inherit the current pool isolation policy, just like the agent.
func (c *Controller) runRuleCommand(ctx context.Context, pool, command string, in io.Reader, out, stderr io.Writer) error {
	cfg := c.config()
	ic := isolatedCommand{Argv: shArgv(command), Pool: pool, Stdin: in, Stdout: out, Stderr: stderr, Name: "rule", Cfg: cfg}
	if !isolates(cfg, pool) {
		ic.Pool, ic.Dir = "", c.root.Dir
	}
	ex, err := c.runIsolated(ctx, ic)
	if err == nil && (ex.ExitCode != 0 || ex.Signal != "") {
		return fmt.Errorf("exit %s", exitText(ex))
	}
	return err
}

func (c *Controller) sessionNew(ctx context.Context, sc scope, p rpc.SessionNewParams) (any, error) {
	if err := requireAdmin(sc, "session new"); err != nil {
		return nil, err
	}
	proj, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	cfg := c.config()
	if p.Pool != "" {
		if err := c.humanSlot(ctx, cfg, p.Pool); err != nil {
			return nil, err
		}
	}
	if err := p.Resolve(cfg); err != nil {
		return nil, err
	}
	t, err := c.newSession(ctx, cfg, sc.actor, proj, p.Pool, p.Agent, p.Key, p.Title, p.DisplayName, p.Repo)
	if err != nil {
		return nil, err
	}
	return rpc.SessionNewResult{Ticket: t, Socket: c.socketPath(t.ID)}, nil
}

// sessionList joins session tickets with the live state of their session
// directories, so store and processes can be compared (plan 8.4 item 5).
func (c *Controller) sessionList(ctx context.Context, sc scope, p rpc.SessionListParams) (any, error) {
	if err := c.requireGrant(sc, "session-list", "session list"); err != nil {
		return nil, err
	}
	q, err := p.Selection(c.now())
	if err != nil {
		return nil, err
	}
	var tickets []domain.Ticket
	for _, s := range q.Statuses {
		ts, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: s, Limit: store.NoLimit})
		if err != nil {
			return nil, err
		}
		tickets = append(tickets, ts...)
	}

	// One query for what every session holds, not one per session.
	inProgress, err := c.store.List(ctx, store.Filter{Status: domain.StatusInProgress, Limit: math.MaxInt32})
	if err != nil {
		return nil, err
	}
	held := map[string][]domain.Ticket{}
	for _, t := range inProgress {
		if t.Holder != "" {
			held[t.Holder] = append(held[t.Holder], t)
		}
	}

	var open []domain.Ticket
	if !q.EndedOnly {
		for _, t := range tickets {
			if t.Status != domain.StatusClosed {
				open = append(open, t)
			}
		}
	}
	// Housekeeping walks the session directories (JOB-32); a
	// request only rechecks the hosts it found.
	orphans := map[string]bool{}
	for _, id := range c.sessionScanner().ScannedOrphans(ctx, open) {
		orphans[id] = true
	}

	out := []rpc.SessionInfo{}
	for _, t := range tickets {
		if !q.Matches(t) {
			continue
		}
		var info rpc.SessionInfo
		if t.Status == domain.StatusClosed && !orphans[t.ID] {
			// Its host is stopped: the state saved at the end is current.
			info = rpc.ClosedSessionInfo(t)
		} else {
			info = c.sessionInfoOf(t.ID, &t, held[t.ID])
		}
		// A closed ticket whose host still runs is a leak too.
		info.Orphan = t.Status == domain.StatusClosed && info.Alive
		delete(orphans, t.ID)
		out = append(out, info)
	}
	if q.EndedOnly {
		return out, nil
	}

	for _, id := range slices.Sorted(maps.Keys(orphans)) {
		if !session.HostAlive(c.root.SessionDir(id)) {
			continue
		}
		info, err := c.sessionInfo(ctx, id)
		if err != nil {
			return nil, err
		}
		if t, err := c.store.Get(ctx, id); err == nil {
			info.Ticket = &t
			if t.Kind == domain.KindSession && t.Status != domain.StatusClosed {
				continue // opened since the pass
			}
		}
		info.Orphan = true
		out = append(out, info)
	}
	return out, nil
}

// sessionInfo reads the live state of one session directory.
func (c *Controller) sessionInfo(ctx context.Context, id string) (rpc.SessionInfo, error) {
	var sess *domain.Ticket
	if t, err := c.store.Get(ctx, id); err == nil {
		sess = &t
	}
	held, err := c.store.List(ctx, store.Filter{Holder: id, Status: domain.StatusInProgress})
	if err != nil {
		return rpc.SessionInfo{ID: id}, err
	}
	return c.sessionInfoOf(id, sess, held), nil
}

// sessionRestart stops a session's host so its driver respawns it with a
// freshly built spec and resumes the conversation (plan 8.4). The
// session's claims are kept and it is not counted as a crash.
func (c *Controller) sessionRestart(ctx context.Context, sc scope, p rpc.SessionRestartParams) (any, error) {
	if err := c.requireGrant(sc, "session-restart", "session restart"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if _, err := c.openSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	restart, err := c.super.RestartRequest(p.ID)
	if err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "session restart requested", "session", p.ID, "now", p.Now)
	restart(p.Now)
	return rpc.SessionRestartResult{ID: p.ID, HostPid: session.HostPid(c.root.SessionDir(p.ID)), Now: p.Now}, nil
}

// sessionCancel cancels the running turn of a controller-driven session
// (#535). Nothing is sent; messages already queued are delivered next.
func (c *Controller) sessionCancel(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if err := requireAdmin(sc, "session cancel"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	cancelled, err := c.super.Cancel(p.ID)
	if err != nil {
		return nil, err
	}
	if !cancelled {
		return rpc.SessionCancelResult{ID: p.ID}, nil
	}
	c.log.InfoContext(ctx, "session cancel requested", "session", p.ID)
	return rpc.SessionCancelResult{ID: p.ID, Cancelled: true}, nil
}

// sessionReap stops orphaned hosts (the startup reapOrphans rule) and, with
// Closed, deletes old closed sessions' directories (plan 8.4 item 5). An
// open session is never touched: only closed tickets' directories are
// removed, and only after their host is dead.
func (c *Controller) sessionReap(ctx context.Context, sc scope, p rpc.SessionReapParams) (any, error) {
	if err := requireAdmin(sc, "session reap"); err != nil {
		return nil, err
	}
	if p.OlderThan <= 0 {
		p.OlderThan = 24 * time.Hour
	}
	res := rpc.SessionReapResult{Stopped: []string{}, Removed: []string{}, DryRun: p.DryRun}
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return nil, err
	}
	for _, id := range c.sessionScanner().Orphans(ctx, open) {
		if !p.DryRun {
			c.log.WarnContext(ctx, "stopping orphaned host", "session", id)
			c.stopHost(c.root.SessionDir(id))
		}
		res.Stopped = append(res.Stopped, id)
	}
	if !p.Closed {
		return res, nil
	}
	closed, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusClosed})
	if err != nil {
		return nil, err
	}
	cutoff := c.now().Add(-p.OlderThan)
	for _, t := range closed {
		dir := c.root.SessionDir(t.ID)
		if t.ClosedAt.IsZero() || t.ClosedAt.After(cutoff) {
			continue
		}
		if _, err := os.Stat(dir); err != nil {
			continue
		}
		// Still alive after the stop above means stopHost could not end it;
		// leave it for a later run rather than delete under a live host.
		if !p.DryRun && session.HostAlive(dir) {
			c.log.WarnContext(ctx, "reap: host still alive, keeping dir", "session", t.ID)
			continue
		}
		if !p.DryRun {
			c.removeWorktree(c.config(), t, "session reap")
			c.log.WarnContext(ctx, "reap: removing session dir", "session", t.ID, "dir", dir)
			if err := os.RemoveAll(c.attachmentDir(t.ID)); err != nil {
				return res, err
			}
			if err := os.RemoveAll(dir); err != nil {
				return res, fmt.Errorf("remove %s: %w", dir, err)
			}
		}
		res.Removed = append(res.Removed, t.ID)
	}
	return res, nil
}

// sessionPrompt shows the prompt a session's next turn would get, each
// part labeled by source (#205). The turn is the ticket the session
// holds, else the next ready ticket in its pool, else a message turn.
// It runs rule commands but changes nothing: the ticket stays
// unclaimed and a pending system turn stays pending.
func (c *Controller) sessionPrompt(ctx context.Context, sc scope, p rpc.SessionPromptParams) (any, error) {
	if err := requireAdmin(sc, "session prompt"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	sess, err := c.openSessionTicket(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	return c.sessions().Prompt(ctx, sess)
}
