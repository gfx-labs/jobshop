package control

import (
	"context"
	"os"
	"path/filepath"
	"time"

	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/stepexec"
)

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
