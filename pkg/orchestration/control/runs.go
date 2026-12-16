package control

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/stepexec"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) runStart(ctx context.Context, sc scope, p rpc.RunStartParams) (any, error) {
	return c.liveRuns().Start(ctx, sc.runScope(), p)
}

func (c *Controller) startRun(ctx context.Context, cfg *config.Config, sc scope, p rpc.RunStartParams, extra map[string]any) (any, error) {
	return c.runService().StartRun(ctx, cfg, sc.runScope(), p, extra)
}

func (c *Controller) planRun(ctx context.Context, cfg *config.Config, sc scope, p rpc.RunStartParams) (workflow.RunPlan, error) {
	return c.runService().PlanRun(ctx, cfg, sc.runScope(), p)
}

func (c *Controller) buildRun(cfg *config.Config, plan workflow.RunPlan, p rpc.RunStartParams, extra map[string]any, parent string) (store.Graph, error) {
	plan.Title = p.Title
	return c.runService().BuildRun(cfg, plan, extra, parent)
}

func (c *Controller) runResult(ctx context.Context, run domain.Ticket) (rpc.RunResult, error) {
	return c.runService().RunResult(ctx, run)
}

func (c *Controller) loadRun(ctx context.Context, id string) (domain.Ticket, domain.RunFields, error) {
	return c.runService().LoadRun(ctx, id)
}

func (c *Controller) runShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	return c.liveRuns().Show(ctx, sc.runScope(), p)
}

func (c *Controller) runList(ctx context.Context, sc scope, p rpc.RunListParams) (any, error) {
	return c.runService().List(ctx, sc.runScope(), p)
}

func (c *Controller) writeRunFields(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields, comment string) (domain.Ticket, error) {
	return c.runService().WriteRunFields(ctx, actor, t, f, comment)
}

func (c *Controller) setRunState(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields, state, resolution string) (domain.Ticket, error) {
	return c.runService().SetRunState(ctx, actor, t, f, state, resolution)
}

func (c *Controller) runCancel(ctx context.Context, sc scope, p rpc.RunCancelParams) (any, error) {
	return c.runService().Cancel(ctx, c.runCaller(sc), p)
}

func (c *Controller) runResume(ctx context.Context, sc scope, p rpc.RunResumeParams) (any, error) {
	return c.liveRuns().Resume(ctx, c.runCaller(sc), p)
}

func (c *Controller) resumeRun(ctx context.Context, sc scope, p rpc.RunResumeParams) (any, error) {
	return c.liveRuns().ResumeSteps(ctx, c.runCaller(sc), p)
}

func (c *Controller) sweepRuns(ctx context.Context, cfg *config.Config) {
	runs := c.runService()
	if c.metricsServing {
		runs.RecordRunGauges = c.recordRunGauges
	}
	runs.SweepRuns(ctx, cfg)
}

// Bind to the current store and clock. The mutexes, reservations and wait
// queue belong to the controller, not to an individual command or pass.
func (c *Controller) runService() *runservice.Service {
	return &runservice.Service{
		Store: runTickets{c.store}, RunMu: &c.runMu, CommentMu: &c.commentMu,
		Log: c.log, Clock: c.clk(), Wakes: &c.waits.Wakes, Commit: c.opt.Commit,
		Placement: resolvePlacement,
		Intake: func(ctx context.Context, cfg *config.Config, plan workflow.RunPlan) error {
			return c.tickets().IntakeRun(ctx, cfg, plan)
		},
		LinearClient: c.linearClientIn, GitHubForRepo: c.githubForRepo,
		PollerContext:       func(ctx context.Context) context.Context { return c.linearSvc().PollerCtx(ctx) },
		RunWaits:            c.runWaits,
		KickHooks:           c.kickHooks,
		RecordRunFinding:    c.recordRunFinding,
		EscalateFailedSteps: c.escalateFailedSteps,
		EscalateRun:         c.escalateRun, EscalationClosed: c.escalationClosed,
		Unblock:      func(ctx context.Context, q domain.Ticket) { c.linearSvc().Unblock(ctx, q) },
		RemoveRunDir: c.removeRunDir, SweepRunDirs: c.sweepRunDirs,
	}
}

func (c *Controller) liveRuns() *runservice.Live {
	svc := c.hooks()
	return &runservice.Live{
		Service: c.runService(), Config: c.config, RunLinks: c.runLinks, HoldChat: c.holdChat,
		FollowLiveLocked: svc.FollowLiveLocked, RepinRun: svc.RepinRun, ResumeHook: svc.ResumeHook, EscalatePool: c.escalatePool,
	}
}

func (sc scope) runScope() runservice.Scope {
	return runservice.Scope{Admin: sc.admin, Actor: sc.actor, Session: sc.session, Project: sc.project}
}

func (c *Controller) runCaller(sc scope) runservice.Caller {
	return runservice.Caller{
		Scope:          sc.runScope(),
		DefaultProject: func() (string, error) { return c.project(sc, "") },
		Current:        func(ctx context.Context, id string) (string, error) { return c.current(ctx, sc, id) },
		HeldClaim:      func(ctx context.Context, id string) (store.Claim, error) { return c.heldClaim(ctx, sc, id) },
		RedactComment:  func(id string, text *string) { c.redactWrite(sc, "comment on", id, text) },
		ReviewFinding:  func(ctx context.Context, step domain.Ticket) { c.recordReviewFinding(ctx, sc, step) },
	}
}

// Adapt store helpers without giving the run service the full store.
type runTickets struct{ store.Store }

func (s runTickets) Children(ctx context.Context, id string) ([]domain.Ticket, error) {
	return store.Children(ctx, s.Store, id)
}

func (s runTickets) OpenRun(ctx context.Context, workflow, key string) (domain.Ticket, error) {
	return store.OpenRun(ctx, s.Store, workflow, key)
}

func (s runTickets) OpenBatch(ctx context.Context, project, key string) (domain.Ticket, error) {
	return store.OpenBatch(ctx, s.Store, project, key)
}

func (s runTickets) Edges(ctx context.Context, id string) ([]domain.Edge, error) {
	return store.Edges(ctx, s.Store, id)
}

func (s runTickets) Comments(ctx context.Context, id string) ([]domain.Comment, error) {
	return store.Comments(ctx, s.Store, id)
}

func (s runTickets) AddComment(ctx context.Context, author, id, body string) (domain.Comment, error) {
	return store.AddComment(ctx, s.Store, author, id, body)
}

func (c *Controller) findingTitle(ctx context.Context, cfg *config.Config, tr config.Trigger, s triggers.Finding, workflow, key string) (string, error) {
	return c.runService().FindingTitle(ctx, cfg, tr, s, workflow, key)
}

func (c *Controller) batchStart(ctx context.Context, sc scope, p rpc.BatchStartParams) (any, error) {
	return c.liveRuns().BatchStart(ctx, sc.runScope(), p)
}

func (c *Controller) sweepBatches(ctx context.Context) {
	c.runService().SweepBatches(ctx)
}

func (c *Controller) batchShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	return c.runService().BatchShow(ctx, c.runCaller(sc), p)
}

func (c *Controller) batchList(ctx context.Context, sc scope, p rpc.BatchListParams) (any, error) {
	return c.runService().BatchList(ctx, sc.runScope(), p)
}

func (c *Controller) settleEscalations(ctx context.Context, runID string) {
	c.runService().SettleEscalations(ctx, runID)
}

func (c *Controller) commentOnce(ctx context.Context, id, text string) {
	c.runService().CommentOnce(ctx, id, text)
}

func (c *Controller) sweepDerived(ctx context.Context, cfg *config.Config) {
	c.runService().SweepDerived(ctx, cfg)
}

func (c *Controller) stepEvent(ctx context.Context, cfg *config.Config, step domain.Ticket) {
	c.runService().StepEvent(ctx, cfg, step)
}

func (c *Controller) stepEvents(ctx context.Context, cfg *config.Config, ids []string) {
	c.runService().StepEvents(ctx, cfg, ids)
}

func (c *Controller) reconcileParents(ctx context.Context, cfg *config.Config, runID string) {
	c.runService().ReconcileParents(ctx, cfg, runID)
}

func (c *Controller) runChanged(ctx context.Context, runID string) {
	c.runService().RunChanged(ctx, runID)
}

// liveGitHubWait reads through the GitHub identity covering each repo,
// falling back to the host token.
type liveGitHubWait struct{ c *Controller }

func (l liveGitHubWait) client(repo string) *github.Client {
	return l.c.githubOrHost(l.c.config(), "", repo)
}

func (l liveGitHubWait) PR(ctx context.Context, repo string, n int) (github.PRInfo, error) {
	return l.client(repo).PR(ctx, repo, n)
}

func (l liveGitHubWait) Reviews(ctx context.Context, repo string, n int) ([]github.Review, error) {
	return l.client(repo).Reviews(ctx, repo, n)
}

func (l liveGitHubWait) Checks(ctx context.Context, repo string, n int, sha string, required bool) ([]github.Check, error) {
	return l.client(repo).Checks(ctx, repo, n, sha, required)
}

func (l liveGitHubWait) WorkflowRuns(ctx context.Context, repo, sha string) ([]github.WorkflowRun, error) {
	return l.client(repo).WorkflowRuns(ctx, repo, sha)
}

func (l liveGitHubWait) Issue(ctx context.Context, repo string, n int) (github.IssueInfo, error) {
	return l.client(repo).Issue(ctx, repo, n)
}

func (l liveGitHubWait) Tag(ctx context.Context, repo, tag string) (bool, error) {
	return l.client(repo).Tag(ctx, repo, tag)
}

func (l liveGitHubWait) Contains(ctx context.Context, repo, sha, head string) (bool, error) {
	return l.client(repo).Contains(ctx, repo, sha, head)
}

// liveLinearWait reads through the identity covering the issue's team.
type liveLinearWait struct{ c *Controller }

func (l liveLinearWait) IssueContext(ctx context.Context, key string) (linear.Context, error) {
	var is linear.Context
	err := l.c.linearSvc().DoKey(ctx, key, func(ctx context.Context, cl *linear.Client) error {
		var err error
		is, err = cl.GetContext(ctx, key, false)
		return err
	})
	return is, err
}

// waitOf returns fields.wait of a task or step, nil for none.
func waitOf(t domain.Ticket) *domain.Wait { return domain.WaitOf(t) }

func withWait(t domain.Ticket, w *domain.Wait) (json.RawMessage, error) {
	return workflow.WithWait(t, w)
}

func (c *Controller) waitAdd(ctx context.Context, sc scope, p rpc.WaitAddParams) (any, error) {
	return c.runService().WaitAdd(ctx, c.runCaller(sc), p)
}

func (c *Controller) waitList(ctx context.Context, sc scope, p rpc.WaitListParams) (any, error) {
	return c.runService().WaitList(ctx, sc.runScope(), p)
}

func (c *Controller) waitClear(ctx context.Context, sc scope, p rpc.WaitClearParams) (any, error) {
	return c.runService().WaitClear(ctx, sc.runScope(), p)
}

func (c *Controller) waiting(ctx context.Context, project string) ([]domain.Ticket, error) {
	return c.runService().Waiting(ctx, project)
}

func (c *Controller) waitHost(src workflow.Source, ths threads.Source) workflow.WaitHost {
	return c.liveRuns().WaitHost(src, liveLinearWait{c}, threads.Replies{E: c.threadEngine(), Src: ths})
}

func (c *Controller) wakeQuestionClosed(t domain.Ticket) {
	c.runService().WakeQuestionClosed(t)
}

// ExitNotYet is the command exit code for "not yet, retry after
// retry_after" (EX_TEMPFAIL). It does not count as a failure.
const ExitNotYet = stepexec.ExitNotYet

func (c *Controller) runAutoSteps(ctx context.Context, cfg *config.Config) {
	steps := runservice.AutoSteps{
		Service: c.runService(), Context: c.ctx, Draining: c.super.drain.Load,
		Go: c.wg.Go, WakePass: c.wakePass, Reservations: &c.auto, Execute: stepHost{c}.Execute,
		Metrics: c.metrics,
	}
	steps.RunAutoSteps(ctx, cfg)
}

// Execute binds the live callback runtime only in the attempt goroutine.
func (h stepHost) Execute(ctx context.Context, a stepexec.Attempt) stepexec.Result {
	c := h.c
	a.Store = c.store
	if a.Step.Type == domain.StepScript {
		svc := c.hooks()
		a.Engine = svc.Engine
		scripts := runservice.Scripts{Store: runTickets{c.store}, FollowLive: svc.FollowLive, CurrentHooks: svc.CurrentHooks}
		a.Inputs = func(ctx context.Context) (stepexec.ScriptInputs, error) {
			return scripts.Inputs(ctx, a.Ticket, a.Fields)
		}
	}
	return c.stepExecutor().Run(ctx, a)
}

// stepHost is what stepexec needs from the controller.
type stepHost struct{ c *Controller }

// Run runs a step command isolated as its pool says (#810): the pool's
// sandbox, user and cgroup, as its sessions get.
func (h stepHost) Run(ctx context.Context, cmd stepexec.Cmd) (proc.Exit, error) {
	ic := hooksvc.Command{Argv: cmd.Argv, Dir: cmd.Dir, Own: cmd.Own, Env: cmd.Env, Name: "step", Cfg: cmd.Cfg, Stdout: cmd.Stdout, Stderr: cmd.Stderr}
	if hooksvc.Isolates(cmd.Cfg, cmd.Pool) {
		ic.Pool = cmd.Pool
	}
	return h.c.hooks().RunIsolated(ctx, ic)
}

func (h stepHost) Worktree(repo, ref, dir, reason, what string) error {
	return h.c.addWorktree(repo, ref, dir, reason, what)
}

func (h stepHost) SlotEnv(ctx context.Context, t domain.Ticket) []string {
	return h.c.slotEnv(ctx, t)
}

func (h stepHost) HostEnv() []string {
	exe, err := h.c.hostExe()
	if err != nil {
		return nil
	}
	return []string{
		"JOBSHOP_BIN=" + exe,
		"PATH=" + filepath.Dir(exe) + string(os.PathListSeparator) + os.Getenv("PATH"),
	}
}

// stepExecutor is the executor for one attempt.
func (c *Controller) stepExecutor() stepexec.Executor {
	return stepexec.Executor{Root: c.root.Dir, Host: stepHost{c}, HTTP: stepHTTP, Now: c.now}
}

// removeRunDir deletes a closed run's worktree and scratch dir.
func (c *Controller) removeRunDir(runID string) {
	if _, err := os.Stat(stepexec.RunDir(c.root.Dir, runID)); err != nil {
		return
	}
	// git worktree remove and a large RemoveAll take a while: outside the
	// tick and the close RPC (JOB-103), one per run dir. A dir left behind
	// is removed by a later sweepRunDirs.
	c.offCalls().Go("rundir\x00"+runID, "run_dir", runDirRemoveTimeout, false, func(ctx context.Context) any {
		stepexec.RemoveRunDir(ctx, c.log, &c.gitMu, c.root.Dir, runID)
		return nil
	})
}

// runDirRemoveTimeout bounds git worktree remove for one run dir.
const runDirRemoveTimeout = 5 * time.Minute

// sweepRunDirs removes run dirs whose run is closed or gone: a close
// that raced a running attempt, or a restart between close and removal.
func (c *Controller) sweepRunDirs() {
	for _, id := range stepexec.StaleRunDirs(c.ctx, c.store, c.root.Dir) {
		c.removeRunDir(id)
	}
}
