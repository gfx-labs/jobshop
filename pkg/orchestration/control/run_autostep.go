package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/gfx-labs/acphost/pkg/proc"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/stepexec"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Command and http steps (#396): the controller claims a ready step that
// has fields.type command or http as holder autoHolder, runs it in a
// goroutine and closes it. No session, no turn. This file keeps the
// claim, lease, record and close; the attempt itself is in stepexec
// (JOB-157).

// autoHolder holds command and http steps while the controller runs them.
const autoHolder = "controller"

// runAutoSteps starts ready command and http steps, and picks up ones it
// held when it stopped. Called every tick.
func (c *Controller) runAutoSteps(ctx context.Context, cfg *config.Config) {
	// Held by the controller but not running here: a restart cut the
	// attempt short.
	held, err := c.store.List(ctx, store.Filter{Kind: domain.KindStep, Holder: autoHolder, Status: domain.StatusInProgress})
	if err != nil {
		return
	}
	held = slices.DeleteFunc(held, func(t domain.Ticket) bool { return c.auto.Active(t.ID) })
	wf := c.newRunWorkflows(ctx, held)
	for _, t := range held {
		c.startAutoStep(ctx, cfg, t, true, wf)
	}
	if c.draining.Load() {
		return
	}
	var todo []domain.Ticket
	for proj := range cfg.Projects {
		ready, err := c.store.List(ctx, store.Filter{Project: proj, Kind: domain.KindStep, Ready: true})
		if err != nil {
			continue
		}
		for _, t := range ready {
			if t.Pool == "" && t.Holder == "" {
				todo = append(todo, t)
			}
		}
	}
	// Ready steps that wait for a free slot stay ready, so their runs are
	// read once per pass, not once per step (#1523).
	wf = c.newRunWorkflows(ctx, todo)
	for _, t := range todo {
		c.startAutoStep(ctx, cfg, t, false, wf)
	}
}

// runWorkflows names the workflow of the runs that steps belong to.
type runWorkflows struct {
	c  *Controller
	by map[string]string
}

// newRunWorkflows reads the runs of steps that need their workflow for
// their config. Two or more runs come from one list of open runs, one run
// from a Get; a run missing from the list is read when asked for.
func (c *Controller) newRunWorkflows(ctx context.Context, steps []domain.Ticket) *runWorkflows {
	w := &runWorkflows{c: c, by: map[string]string{}}
	need := map[string]bool{}
	for _, t := range steps {
		if sf, err := domain.DecodeFields[domain.StepFields](t); err == nil && sf.Auto() && sf.Type != domain.StepScript {
			if _, ok := stepexec.CommandConfig(sf); !ok {
				need[sf.Run] = true
			}
		}
	}
	if len(need) < 2 {
		return w
	}
	runs, err := c.store.List(ctx, store.Filter{
		Kind: domain.KindRun, Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress}, Limit: store.NoLimit,
	})
	if err != nil {
		return w
	}
	for _, r := range runs {
		if need[r.ID] {
			if rf, err := domain.DecodeFields[domain.RunFields](r); err == nil {
				w.by[r.ID] = rf.Workflow
			}
		}
	}
	return w
}

// name is the workflow of run id.
func (w *runWorkflows) name(ctx context.Context, id string) (string, bool) {
	if n, ok := w.by[id]; ok {
		return n, true
	}
	_, rf, err := w.c.loadRun(ctx, id)
	if err != nil {
		return "", false
	}
	w.by[id] = rf.Workflow
	return rf.Workflow, true
}

// autoStepConfig finds the step's config: in its fields for a script or
// callback command step, else through its run's workflow.
func (c *Controller) autoStepConfig(ctx context.Context, cfg *config.Config, t domain.Ticket, wf *runWorkflows) (config.Step, domain.StepFields, bool) {
	sf, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil || !sf.Auto() {
		return config.Step{}, sf, false
	}
	if sf.Type == domain.StepScript {
		return stepexec.ScriptConfig(sf), sf, true
	}
	if s, ok := stepexec.CommandConfig(sf); ok {
		return s, sf, true
	}
	name, ok := wf.name(ctx, sf.Run)
	if !ok {
		return config.Step{}, sf, false
	}
	for _, s := range cfg.Workflows[name].Steps {
		if s.ID == sf.Step && s.Type == sf.Type {
			return s, sf, true
		}
	}
	return config.Step{}, sf, false
}

// startAutoStep claims t (unless held already) and runs one attempt.
func (c *Controller) startAutoStep(ctx context.Context, cfg *config.Config, t domain.Ticket, held bool, wf *runWorkflows) {
	if held && c.auto.Active(t.ID) {
		return
	}
	s, sf, ok := c.autoStepConfig(ctx, cfg, t, wf)
	if !ok {
		return
	}
	// A retry after restart keeps its claim and attempt key. A lost
	// attempt with on_restart: fail is released before applying limits.
	cl := store.Claim{TicketID: t.ID, Holder: autoHolder, Fence: t.Fence}
	if held && s.OnRestart == config.OnRestartFail {
		if t2, err := c.store.Release(ctx, "", t.ID, &cl, store.Outcome{Reason: "controller restarted during the attempt (on_restart: fail)"}); err == nil {
			c.log.WarnContext(ctx, "step attempt lost on restart", "ticket", t.ID, "step", s.ID)
			c.stepEvent(ctx, cfg, t2)
		}
		return
	}
	done := c.auto.Reserve(t, s)
	if done == nil {
		return
	}
	// The lease covers the attempt plus a margin; the controller renews
	// nothing, so an attempt that outlives it is a lost attempt.
	lease := s.Timeout.Or(config.DefaultStepTimeout) + time.Minute
	var err error
	if held {
		cl, err = c.store.Heartbeat(ctx, cl, lease)
	} else {
		t, cl, err = c.store.Claim(ctx, t.ID, autoHolder, lease)
	}
	if err != nil {
		done()
		return
	}
	attemptKey := fmt.Sprintf("%s/%s/%d", sf.Run, s.ID, cl.Fence)
	c.wg.Go(func() {
		defer done()
		// The attempt keeps the config of the pass that started it.
		c.runAutoAttempt(cfg, t, cl, s, sf, attemptKey)
	})
}

// runAutoAttempt runs one attempt and records it.
func (c *Controller) runAutoAttempt(cfg *config.Config, t domain.Ticket, cl store.Claim, s config.Step, sf domain.StepFields, attemptKey string) {
	ctx := c.ctx
	start := c.now()
	a := stepexec.Attempt{Cfg: cfg, Ticket: t, Step: s, Fields: sf, Key: attemptKey}
	res := stepHost{c}.Execute(ctx, a)
	if ctx.Err() != nil {
		// Shutdown cut the attempt: leave the claim for on_restart.
		return
	}
	if res.Result == stepexec.ResultNotYet && res.RetryAfter <= 0 {
		res.RetryAfter = s.RetryAfter.Or(config.DefaultStepRetryAfter)
	}
	attrs := metric.WithAttributes(telemetry.AttrStep.String(s.ID), telemetry.AttrStepType.String(s.Type),
		telemetry.AttrResult.String(res.Result))
	c.metrics.StepDuration.Record(ctx, c.now().Sub(start).Seconds(), attrs)
	c.metrics.StepResults.Add(ctx, 1, attrs)
	c.finishAutoStep(ctx, cfg, t, cl, sf, res)
}

// finishAutoStep writes the attempt's record on the step and closes,
// defers or fails it.
func (c *Controller) finishAutoStep(ctx context.Context, cfg *config.Config, t domain.Ticket, cl store.Claim, sf domain.StepFields, res stepexec.Result) {
	sf.Command, sf.Output, sf.Outcome, sf.Result = res.Command, res.Output, res.Outcome, res.Result
	sf = stepexec.ApplyScript(sf, res)
	b, err := json.Marshal(sf)
	if err == nil {
		_, err = c.store.Update(ctx, autoHolder, t.ID, store.Update{Fields: b})
	}
	if err != nil {
		c.log.ErrorContext(ctx, "step record", "ticket", t.ID, "err", err)
	}
	note := fmt.Sprintf("%s %s: %s", sf.Type, res.Command, res.Result)
	if res.Err != "" {
		note += " (" + res.Err + ")"
	}
	_, _ = store.AddComment(ctx, c.store, autoHolder, t.ID, note)
	switch res.Result {
	case stepexec.ResultOK:
		t, err = store.Close(ctx, c.store, autoHolder, t.ID, &cl, "done")
	case stepexec.ResultNotYet:
		t, err = c.store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: "not yet", Until: c.now().Add(res.RetryAfter)})
	default:
		t, err = store.Close(ctx, c.store, autoHolder, t.ID, &cl, "failed")
	}
	if err != nil {
		c.log.ErrorContext(ctx, "step finish", "ticket", t.ID, "result", res.Result, "err", err)
		return
	}
	c.log.InfoContext(ctx, "step attempt", "ticket", t.ID, "step", sf.Step, "type", sf.Type, "result", res.Result)
	c.stepEvent(ctx, cfg, t)
	// The steps after this one may be ready now (JOB-193).
	if domain.StepFinished(t) {
		c.wakePass()
	}
}

// scriptInputs loads the run and step envelopes and the program the run
// pinned. A run of a pin_callbacks workflow whose callback code changed
// since it started fails the attempt rather than running new code against
// old state.
func (c *Controller) scriptInputs(ctx context.Context, t domain.Ticket, sf domain.StepFields) (stepexec.ScriptInputs, error) {
	runTicket, err := c.store.Get(ctx, sf.Run)
	if err != nil {
		return stepexec.ScriptInputs{}, err
	}
	rf, err := domain.DecodeFields[domain.RunFields](runTicket)
	if err != nil {
		return stepexec.ScriptInputs{}, err
	}
	if rf.Automation == nil {
		return stepexec.ScriptInputs{}, errors.New("script step outside a callback workflow")
	}
	// A workflow that follows the live callbacks moves the run to them first.
	if runTicket, rf, err = c.followLive(ctx, runTicket, rf); err != nil {
		return stepexec.ScriptInputs{}, err
	}
	rt := c.liveHooks()
	if !hooks.RunAllowed(rt.Programs, rt.Config, rf.Workflow, rf.Automation.Digest) {
		return stepexec.ScriptInputs{}, errors.New("workflow callback code changed since the run started: restore it or cancel the run")
	}
	program := rt.Programs[sf.ScriptHook]
	if program == nil {
		return stepexec.ScriptInputs{}, fmt.Errorf("callback %s is not loaded", sf.ScriptHook)
	}
	children, err := store.Children(ctx, c.store, sf.Run)
	if err != nil {
		return stepexec.ScriptInputs{}, err
	}
	run := &hooks.Run{ID: runTicket.ID, Workflow: rf.Workflow, Key: rf.Key, Project: runTicket.Project, Inputs: rf.Inputs, Vars: rf.Vars, State: rf.State, Steps: []hooks.Step{}}
	var step hooks.Step
	for _, child := range children {
		if child.Kind != domain.KindStep {
			continue
		}
		in, err := hooks.StepInput(child)
		if err != nil {
			return stepexec.ScriptInputs{}, err
		}
		run.Steps = append(run.Steps, in)
		if child.ID == t.ID {
			step = in
		}
	}
	return stepexec.ScriptInputs{Run: run, Step: &step, Program: program}, nil
}

// Execute binds the live callback runtime only in the attempt goroutine.
func (h stepHost) Execute(ctx context.Context, a stepexec.Attempt) stepexec.Result {
	c := h.c
	a.Store = c.store
	if a.Step.Type == domain.StepScript {
		a.Engine = c.hookEngine()
		a.Inputs = func(ctx context.Context) (stepexec.ScriptInputs, error) {
			return c.scriptInputs(ctx, a.Ticket, a.Fields)
		}
	}
	return c.stepExecutor().Run(ctx, a)
}

// stepHost is what stepexec needs from the controller.
type stepHost struct{ c *Controller }

// Run runs a step command isolated as its pool says (#810): the pool's
// sandbox, user and cgroup, as its sessions get.
func (h stepHost) Run(ctx context.Context, cmd stepexec.Cmd) (proc.Exit, error) {
	ic := isolatedCommand{Argv: cmd.Argv, Dir: cmd.Dir, Own: cmd.Own, Env: cmd.Env, Name: "step", Cfg: cmd.Cfg, Stdout: cmd.Stdout, Stderr: cmd.Stderr}
	if isolates(cmd.Cfg, cmd.Pool) {
		ic.Pool = cmd.Pool
	}
	return h.c.runIsolated(ctx, ic)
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
