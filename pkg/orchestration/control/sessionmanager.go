package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

const (
	resolutionCrashed = sessionmanager.Crashed
	resolutionStuck   = sessionrun.Stuck
	promptCommentSize = sessionrun.PromptCommentSize
)

// sessions binds the controller lifetime, shared supervisor and pool policies.
func (c *Controller) sessions() *sessionmanager.Manager {
	return c.super.manager.get(func() *sessionmanager.Manager { return newSessionManager(c) })
}

// Construct once. Only the long-lived drivers use live config callbacks;
// synchronous tick work receives the config and lease from that pass.
func newSessionManager(c *Controller) *sessionmanager.Manager {
	return &sessionmanager.Manager{
		Super: c.super.Supervisor, Store: sessionmanager.BindStore(c.store), Root: c.root,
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
	if !c.super.drain.Load() && held != nil {
		c.reconcile(ctx, cfg, held)
	}
}

func (c *Controller) stopAll() {
	c.super.drain.Store(true)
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

func (c *Controller) slotCapacity(ctx context.Context, cfg *config.Config, pool string) int {
	return c.sessions().SlotCapacity(ctx, cfg, pool)
}

func (c *Controller) removeSlotHome(cfg *config.Config, t domain.Ticket) {
	c.sessions().RemoveSlotHome(cfg, t)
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
func hostInheritedEnv() []string               { return session.InheritedEnv() }
