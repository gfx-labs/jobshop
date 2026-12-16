package runservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Runs (docs/plan.md section 6 "Runs and workflows", docs/notes/89-runs.md). A run is a
// kind run ticket with no pool; its steps are kind step children, each
// blocked on the previous one. Failure counting and needs_human are
// separate (#90).

// Start applies the RPC intake gate before preparing the run.
func (c *Live) Start(ctx context.Context, sc rpc.Whoami, p rpc.RunStartParams) (any, error) {
	if !p.Force {
		if err := c.eligibleRun(ctx, p); err != nil {
			return nil, err
		}
	}
	return c.StartRun(ctx, c.Config(), sc, p, nil)
}

// eligibleRun is the intake gate (`linear eligible`) for a run start of a
// workflow with a Linear issue var (JOB-69). A done, canceled, archived
// or blocked issue, one with a skip label, or one with an open run under
// another key is refused with the reason. Blockers are ignored with
// --after. A start whose key has an open run returns that run, as
// without the gate. A Linear read error refuses too: --force starts
// anyway.
func (c *Live) eligibleRun(ctx context.Context, p rpc.RunStartParams) error {
	w, ok := c.Config().Workflows[p.Workflow]
	if !ok || w.Tracker != config.TrackerLinear || w.Issue == "" || w.PR != "" {
		return nil // PlanRun reports an unknown workflow
	}
	key := strings.ToUpper(strings.TrimSpace(p.Vars[w.Issue]))
	if !linear.KeyPattern.MatchString(key) {
		return nil // PlanRun reports a bad key
	}
	if p.Key != "" {
		if _, err := store.OpenRun(ctx, c.Store, p.Workflow, p.Key); err == nil {
			return nil
		}
	}
	cl, err := c.LinearClient(c.Config(), key)
	if err != nil {
		return fmt.Errorf("%w: intake gate for %s: %w (--force skips the gate)", domain.ErrInvalid, key, err)
	}
	lctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	is, err := cl.GetContext(lctx, key, false)
	if err != nil {
		return fmt.Errorf("%w: intake gate for %s: %w (--force skips the gate)", domain.ErrInvalid, key, err)
	}
	open := ""
	for _, st := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
		runs, err := c.Store.List(ctx, store.Filter{Kind: domain.KindRun, Status: st})
		if err != nil {
			return err
		}
		for _, r := range runs {
			if strings.EqualFold(domain.MetaString(r.Meta, "linear", "issue"), key) {
				open = r.ID
			}
		}
	}
	// With --after the first step waits on the dependency's run (#149),
	// so a blocker is expected; the other reasons still refuse.
	if len(p.After) > 0 {
		is.Blockers = nil
	}
	e := linear.Eligible(is, c.linearSkipLabels(key), open)
	if !e.Eligible {
		return fmt.Errorf("%w: %s is not eligible: %s (--force starts it anyway)", domain.ErrInvalid, key, e.Reason)
	}
	return nil
}

// linearSkipLabels are the skip_labels of the linear_issue_no_run signals
// for key's team: the labels the pack's linear_skip_labels names.
func (c *Live) linearSkipLabels(key string) []string {
	team, _ := linear.Team(key)
	cfg := c.Config()
	var out []string
	for _, name := range slices.Sorted(maps.Keys(cfg.Triggers)) {
		for _, sig := range cfg.Triggers[name].When.Scan {
			if sig.Signal == config.SignalLinearIssueNoRun && strings.EqualFold(sig.Team, team) {
				out = append(out, config.SplitList(sig.SkipLabels)...)
			}
		}
	}
	return out
}

// StartRun is run start for the RPC and for run: triggers. extra is added
// to the run ticket's meta (the trigger link); steps do not get it.
func (c *Service) StartRun(ctx context.Context, cfg *config.Config, sc rpc.Whoami, p rpc.RunStartParams, extra map[string]any) (any, error) {
	start, err := c.PrepareRun(ctx, cfg, sc, p)
	if err != nil {
		return nil, err
	}
	// Serialize starts so two starts with one key cannot both miss.
	c.RunMu.Lock()
	defer c.RunMu.Unlock()
	if p.Key != "" {
		t, err := store.OpenRun(ctx, c.Store, p.Workflow, p.Key)
		if err == nil {
			res, err := c.RunResult(ctx, t)
			if err != nil {
				return nil, err
			}
			res.Existing = true
			return res, nil
		}
		if !errors.Is(err, domain.ErrNotFound) {
			return nil, err
		}
	}
	g, err := c.BuildRun(cfg, start, extra, "")
	if err != nil {
		return nil, err
	}
	out, err := c.Store.Apply(ctx, sc.Actor, g)
	if err != nil {
		return nil, err
	}
	c.Log.InfoContext(ctx, "run started", "run", out[0].ID, "workflow", p.Workflow, "key", p.Key, "steps", len(out)-1)
	c.KickHooks()
	return rpc.RunResult{Run: out[0], Steps: out[1:]}, nil
}

// PrepareRun completes intake and title reads before the caller takes RunMu.
func (c *Service) PrepareRun(ctx context.Context, cfg *config.Config, sc rpc.Whoami, p rpc.RunStartParams) (workflow.RunPlan, error) {
	plan, err := c.PlanRun(ctx, cfg, sc, p)
	if err != nil {
		return workflow.RunPlan{}, err
	}
	plan.Title, err = c.planTitle(ctx, cfg, plan.Workflow, plan.Vars, p)
	return plan, err
}

// PlanRun checks placement, project scope, dependencies and intake.
func (c *Service) PlanRun(ctx context.Context, cfg *config.Config, sc rpc.Whoami, p rpc.RunStartParams) (workflow.RunPlan, error) {
	start := workflow.Start{Name: p.Workflow, RequestedProject: p.Project, Key: p.Key, Supplied: p.Vars, Inputs: p.Inputs, After: p.After}
	plan, err := workflow.PlanRun(cfg, start, c.Placement, func(project string) error {
		if !sc.Admin && sc.Project != project {
			return forbidden("session is scoped to project %s", sc.Project)
		}
		return nil
	})
	if err != nil {
		return workflow.RunPlan{}, err
	}
	for _, id := range p.After {
		t, err := c.Store.Get(ctx, id)
		if err != nil {
			return workflow.RunPlan{}, fmt.Errorf("after %s: %w", id, err)
		}
		if !sc.Admin && t.Project != sc.Project {
			return workflow.RunPlan{}, forbidden("after %s: session is scoped to project %s", id, sc.Project)
		}
	}
	if err := c.Intake(ctx, cfg, plan); err != nil {
		return workflow.RunPlan{}, err
	}
	return plan, nil
}

// BuildRun allocates ticket IDs without committing the graph.
func (c *Service) BuildRun(cfg *config.Config, plan workflow.RunPlan, extra map[string]any, parent string) (store.Graph, error) {
	graph, err := plan.Build(cfg, c.Store.NewID, extra, parent)
	if err != nil {
		return store.Graph{}, err
	}
	return runGraph(graph), nil
}

// Workflow tickets use the store's default priority and have no holder.
func runGraph(graph workflow.Graph) store.Graph {
	g := store.Graph{Edges: graph.Edges, Tickets: make([]store.NewTicket, len(graph.Tickets))}
	for i, t := range graph.Tickets {
		g.Tickets[i] = store.NewTicket{
			ID: t.ID, Project: t.Project, Kind: t.Kind, Title: t.Title, Body: t.Body, Pool: t.Pool,
			Meta: t.Meta, Fields: t.Fields, ParentID: t.ParentID, DeferUntil: t.DeferUntil,
		}
	}
	return g
}

// gateSteps opens or skips gated steps whose needs have all finished,
// repeating while a skip unblocks more. It returns the run's steps as the
// last read saw them, so the caller need not read them again; nil when
// they could not be read or the bound was hit.
func (c *Service) gateSteps(ctx context.Context, runID string) []domain.Ticket {
	c.RunMu.Lock()
	defer c.RunMu.Unlock()
	for range 64 { // bound: each pass finishes at least one step
		steps, err := store.Children(ctx, c.Store, runID)
		if err != nil {
			return nil
		}
		decisions := workflow.Gates(steps)
		if len(decisions) == 0 {
			return steps
		}
		for _, d := range decisions {
			if d.Open {
				var zero time.Time
				if _, err := c.Store.Update(ctx, "controller", d.ID, store.Update{DeferUntil: &zero}); err != nil {
					c.Log.ErrorContext(ctx, "open gated step", "step", d.ID, "err", err)
					return nil
				}
				c.Log.InfoContext(ctx, "gated step opened", "run", runID, "step", d.Name)
			} else {
				if _, err := c.closeTicket(ctx, "controller", d.ID, nil, domain.StepSkipped); err != nil {
					c.Log.ErrorContext(ctx, "skip step", "step", d.ID, "err", err)
					return nil
				}
				_, _ = store.AddComment(ctx, c.Store, "controller", d.ID, fmt.Sprintf("Skipped: step %s outcome %q, wanted %q.",
					d.Source, d.Outcome, d.Want))

				c.Log.InfoContext(ctx, "step skipped", "run", runID, "step", d.Name)
			}
		}
	}
	return nil
}

// RunResult loads the run's steps and outstanding resource waits.
func (c *Service) RunResult(ctx context.Context, run domain.Ticket) (rpc.RunResult, error) {
	steps, err := store.Children(ctx, c.Store, run.ID)
	if err != nil {
		return rpc.RunResult{}, err
	}
	waits, err := c.RunWaits(ctx, steps)
	if err != nil {
		return rpc.RunResult{}, err
	}
	return rpc.RunResult{Run: run, Steps: steps, Waits: waits}, nil
}

// LoadRun reads an internal run reference. RPCs use getRun to check scope first.
func (c *Service) LoadRun(ctx context.Context, id string) (domain.Ticket, domain.RunFields, error) {
	return workflow.TicketSource(c.Store.Get).LoadRun(ctx, id)
}

// getRun loads a run the caller may see.
func (c *Service) getRun(ctx context.Context, sc rpc.Whoami, id string) (domain.Ticket, domain.RunFields, error) {
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return t, domain.RunFields{}, err
	}
	if t.Kind != domain.KindRun {
		return t, domain.RunFields{}, fmt.Errorf("%w: %s is a %s, not a run", domain.ErrInvalid, id, t.Kind)
	}
	if !sc.Admin && t.Project != sc.Project {
		return t, domain.RunFields{}, forbidden("session is scoped to project %s", sc.Project)
	}
	f, err := domain.DecodeFields[domain.RunFields](t)
	return t, f, err
}

// Show includes tracker links and PR state for a visible run.
func (c *Live) Show(ctx context.Context, sc rpc.Whoami, p rpc.IDParams) (any, error) {
	t, _, err := c.getRun(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	result, err := c.RunResult(ctx, t)
	if err != nil {
		return result, err
	}
	result.Links, result.PRState, err = c.RunLinks(ctx, t, result.Steps)
	return result, err
}

// List returns the newest runs visible in the requested scope.
func (c *Service) List(ctx context.Context, sc rpc.Whoami, p rpc.RunListParams) ([]domain.Ticket, error) {
	if !sc.Admin {
		p.Project = sc.Project
	}
	f := store.Filter{Kind: domain.KindRun, Project: p.Project, State: p.State, Workflow: p.Workflow, Key: p.Key, Order: store.OrderNewest, Limit: p.Limit}
	if p.State == runListOpen {
		// Running and needs_human runs are the ones not yet closed.
		f.State = ""
		f.Statuses = []domain.Status{domain.StatusOpen, domain.StatusInProgress}
	}
	return c.Store.List(ctx, f)
}

// runListOpen is the RunListParams.State that selects every run not done or
// cancelled (#1353).
const runListOpen = "open"

// WriteRunFields commits a decision about one snapshot, never a newer run.
func (c *Service) WriteRunFields(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields, comment string) (domain.Ticket, error) {
	b, err := json.Marshal(f)
	if err != nil {
		return t, err
	}
	return c.Store.Update(ctx, actor, t.ID, store.Update{Fields: b, Comment: comment, IfRevision: t.Revision})
}

// SetRunState writes fields.state, closing the run with resolution when
// it is not empty.
func (c *Service) SetRunState(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields, state, resolution string) (domain.Ticket, error) {
	f.State = state
	if state != domain.RunNeedsHuman {
		f.HookError = "" // the hook failure no longer holds the run
	}
	t, err := c.WriteRunFields(ctx, actor, t, f, "")
	if err != nil {
		return t, err
	}
	c.Wakes.Subjects(workflow.RunSubject(t.ID))
	if state == domain.RunNeedsHuman {
		c.RecordRunFinding(ctx, t, f)
	}
	if resolution == "" {
		if state == domain.RunRunning {
			// A resumed run no longer needs its earlier escalations (JOB-195).
			c.SettleEscalations(ctx, t.ID)
		}
		return t, nil
	}
	t, err = c.closeTicket(ctx, actor, t.ID, nil, resolution)
	if err == nil {
		c.RemoveRunDir(t.ID)
		c.SettleEscalations(ctx, t.ID)
	}
	return t, err
}

// Cancel closes the run and its steps before reconciling its batch.
func (c *Service) Cancel(ctx context.Context, sc Caller, p rpc.RunCancelParams) (any, error) {
	res, err := c.cancelRun(ctx, sc, p)
	if err == nil {
		c.RunChanged(ctx, p.ID)
	}
	return res, err
}

func (c *Service) cancelRun(ctx context.Context, sc Caller, p rpc.RunCancelParams) (any, error) {
	c.RunMu.Lock()
	defer c.RunMu.Unlock()
	t, f, err := c.getRun(ctx, sc.Whoami, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: run %s", domain.ErrClosed, t.ID)
	}
	// The reason first: a failed cancel keeps it, and a run closed by the
	// cancel can take no comment.
	if reason := strings.TrimSpace(p.Reason); reason != "" {
		sc.RedactComment(t.ID, &reason)
		if _, err := store.AddComment(ctx, c.Store, sc.Actor, t.ID, "Cancelled: "+reason); err != nil {
			return nil, err
		}
	}
	steps, err := store.Children(ctx, c.Store, t.ID)
	if err != nil {
		return nil, err
	}
	for _, s := range steps {
		if s.Status == domain.StatusClosed {
			continue
		}
		// Administrative close: a session holding the step loses it.
		if _, err := c.closeTicket(ctx, sc.Actor, s.ID, nil, domain.RunCancelled); err != nil {
			return nil, err
		}
	}
	if _, err := c.SetRunState(ctx, sc.Actor, t, f, domain.RunCancelled, domain.RunCancelled); err != nil {
		return nil, err
	}
	c.Log.InfoContext(ctx, "run cancelled", "run", t.ID, "by", sc.Actor)
	return c.currentRunResult(ctx, t.ID)
}

func (c *Service) currentRunResult(ctx context.Context, id string) (any, error) {
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return c.RunResult(ctx, t)
}

// Resume retries work, then notifies the batch and hook worker.
func (c *Live) Resume(ctx context.Context, sc Caller, p rpc.RunResumeParams) (any, error) {
	res, err := c.ResumeSteps(ctx, sc, p)
	if err == nil {
		c.RunChanged(ctx, p.ID)
		c.KickHooks()
	}
	return res, err
}

// ResumeSteps retries a hook or step under the run lock without notifying its parent.
func (c *Live) ResumeSteps(ctx context.Context, sc Caller, p rpc.RunResumeParams) (any, error) {
	c.RunMu.Lock()
	defer c.RunMu.Unlock()
	t, f, err := c.getRun(ctx, sc.Whoami, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: run %s", domain.ErrClosed, t.ID)
	}
	// A run of a workflow that follows the live callbacks, stranded before
	// that was the default, moves to them here; --repin then has nothing left.
	if t, f, err = c.FollowLiveLocked(ctx, t, f); err != nil {
		return nil, err
	}
	if p.Repin {
		// It swaps the code and authority the run executes under.
		if !sc.Admin {
			return nil, forbidden("run resume --repin needs the admin socket")
		}
		if t, f, err = c.RepinRun(ctx, sc.Actor, t, f); err != nil {
			return nil, err
		}
	}
	if p.Step == "" && f.Automation != nil && f.State == domain.RunNeedsHuman {
		resumed, err := c.ResumeHook(ctx, sc.Actor, t, f)
		if err != nil {
			return nil, err
		}
		if !resumed {
			if resumed, err = c.recompleteRun(ctx, sc.Actor, t, f); err != nil {
				return nil, err
			}
		}
		if resumed {
			return c.currentRunResult(ctx, t.ID)
		}
	}
	steps, err := store.Children(ctx, c.Store, t.ID)
	if err != nil {
		return nil, err
	}
	step, sf, err := workflow.ResumeStep(t.ID, p.Step, steps)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(sf)
	if err != nil {
		return nil, err
	}
	if step.Status == domain.StatusClosed && step.Resolution == "done" {
		// Reopening a finished step is a review finding against it.
		sc.ReviewFinding(ctx, *step)
	}
	if step.Status == domain.StatusClosed || (step.Status == domain.StatusOpen && sf.Failures > 0) {
		// A failed attempt or a rejected result goes to the retry pool.
		c.EscalatePool(ctx, c.Config(), step, "resumed by "+sc.Actor)
	}
	if step.Status == domain.StatusClosed {
		if _, err := c.Store.Update(ctx, sc.Actor, step.ID, store.Update{Reopen: true}); err != nil {
			return nil, err
		}
	}
	if _, err := c.Store.Update(ctx, sc.Actor, step.ID, store.Update{Fields: b}); err != nil {
		return nil, err
	}
	if f.State != domain.RunRunning {
		if _, err := c.SetRunState(ctx, sc.Actor, t, f, domain.RunRunning, ""); err != nil {
			return nil, err
		}
	}
	_, _ = store.AddComment(ctx, c.Store, sc.Actor, step.ID, fmt.Sprintf("Resumed by %s; failures and review rounds reset.", sc.Actor))
	c.Log.InfoContext(ctx, "run resumed", "run", t.ID, "step", sf.Step, "by", sc.Actor)
	return c.currentRunResult(ctx, t.ID)
}

// recompleteRun resumes a needs_human callback run whose steps all
// finished and that has no failed invocation to retry: it forgets the
// last finished step's completion and sets the run running, so the next
// hook drain runs on_step_completed for that step again (#1246). It
// reports false when a step is unfinished, which plain resume handles.
// The caller holds RunMu.
func (c *Service) recompleteRun(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields) (bool, error) {
	steps, err := store.Children(ctx, c.Store, t.ID)
	if err != nil {
		return false, err
	}
	f, last, err := workflow.Recomplete(f, steps)
	if err != nil || last == "" {
		return false, err
	}
	if _, err := c.SetRunState(ctx, actor, t, f, domain.RunRunning, ""); err != nil {
		return false, err
	}
	_, _ = store.AddComment(ctx, c.Store, actor, t.ID, fmt.Sprintf("Resumed by %s: every step finished, so on_step_completed runs again for %s.", actor, last))
	return true, nil
}

// CompleteRun closes a running run done once every step is closed done
// or skipped.
// Called after a step closes and on each tick (a close by another path,
// or a controller restart between the two writes, is caught there).
func (c *Service) CompleteRun(ctx context.Context, runID string) {
	c.RunMu.Lock()
	defer c.RunMu.Unlock()
	t, f, err := c.LoadRun(ctx, runID)
	if err != nil || t.Kind != domain.KindRun || t.Status == domain.StatusClosed || f.State != domain.RunRunning || f.Automation != nil {
		return
	}
	steps, err := store.Children(ctx, c.Store, runID)
	if err != nil || workflow.RunDecision(f, steps) != domain.RunDone {
		return
	}
	if _, err := c.SetRunState(ctx, "controller", t, f, domain.RunDone, "done"); err != nil {
		c.Log.ErrorContext(ctx, "complete run", "run", runID, "err", err)
		return
	}
	c.Log.InfoContext(ctx, "run done", "run", runID, "workflow", f.Workflow)
}

// SweepRuns completes or escalates running runs and repairs escalations
// for needs_human runs, then sets the needs_human gauge. The tick kicks
// the hooks after it and sweeps batches after that, so each run's own
// batch event and kick (ReconcileParents) would only repeat them.
func (c *Service) SweepRuns(ctx context.Context, cfg *config.Config) {
	if c.RecordRunGauges != nil {
		defer c.RecordRunGauges(ctx, cfg)
	}
	c.SweepRunDirs()
	for _, state := range []string{domain.RunRunning, domain.RunNeedsHuman} {
		runs, err := c.Store.List(ctx, store.Filter{Kind: domain.KindRun, State: state, Order: store.OrderNewest})
		if err != nil {
			return
		}
		runs = slices.DeleteFunc(runs, func(r domain.Ticket) bool { return r.Status == domain.StatusClosed })
		for batch := range slices.Chunk(runs, 32) {
			c.checkRunBatch(ctx, cfg, batch)
		}
	}
}

// checkRunBatch uses a bounded child snapshot only to skip idle running
// runs. Any possible action follows the regular path with fresh reads and
// its existing locks and revision checks. Step events also take that path;
// a change after this snapshot is picked up by its event or the next sweep.
func (c *Service) checkRunBatch(ctx context.Context, cfg *config.Config, runs []domain.Ticket) {
	checks := workflow.RunsToCheck(runs, func(ids []string) ([]domain.Ticket, error) {
		return c.Store.List(ctx, store.Filter{ParentIDs: ids, Order: store.OrderIndex, Limit: store.NoLimit})
	})
	for _, id := range checks {
		c.reconcileRun(ctx, cfg, id)
	}
}
