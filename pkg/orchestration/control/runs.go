package control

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
	"github.com/gfx-labs/jobshop/pkg/integrations/azdo"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Runs (docs/plan.md section 6 "Runs and workflows"). A run is a kind run
// ticket with no pool; its steps are kind step children, each blocked on the
// previous one. Failure counting and needs_human are separate (#90).

// runStart applies the RPC intake gate before preparing the run.
func (c *Controller) runStart(ctx context.Context, sc scope, p rpc.RunStartParams) (any, error) {
	if !p.Force {
		if err := c.eligibleRun(ctx, p); err != nil {
			return nil, err
		}
	}
	return c.startRun(ctx, c.config(), sc, p, nil)
}

// eligibleRun is the intake gate (`linear eligible`) for a run start of a
// workflow with a Linear issue var (JOB-69). A done, canceled, archived
// or blocked issue, one with a skip label, or one with an open run under
// another key is refused with the reason. Blockers are ignored with
// --after. A start whose key has an open run returns that run, as
// without the gate. A Linear read error refuses too: --force starts
// anyway.
func (c *Controller) eligibleRun(ctx context.Context, p rpc.RunStartParams) error {
	cfg := c.config()
	w, ok := cfg.Workflows[p.Workflow]
	if !ok || w.Issue == "" || w.PR != "" {
		return nil // planRun reports an unknown workflow
	}
	if w.Tracker == config.TrackerAzDO {
		return c.eligibleAzDORun(ctx, cfg, w, p)
	}
	if w.Tracker != config.TrackerLinear {
		return nil
	}
	key := strings.ToUpper(strings.TrimSpace(p.Vars[w.Issue]))
	if !linear.KeyPattern.MatchString(key) {
		return nil // planRun reports a bad key
	}
	if p.Key != "" {
		if _, err := store.OpenRun(ctx, c.store, p.Workflow, p.Key); err == nil {
			return nil
		}
	}
	cl, err := c.linearClientIn(cfg, key)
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
		runs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun, Status: st})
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
	e := linear.Eligible(is, linearSkipLabels(cfg, key), open)
	if !e.Eligible {
		return fmt.Errorf("%w: %s is not eligible: %s (--force starts it anyway)", domain.ErrInvalid, key, e.Reason)
	}
	return nil
}

func (c *Controller) eligibleAzDORun(ctx context.Context, cfg *config.Config, w config.Workflow, p rpc.RunStartParams) error {
	scope := strings.TrimSpace(w.AzDOProject)
	if scope == "" {
		return nil // planRun reports missing azdo_project
	}
	raw := strings.TrimSpace(p.Vars[w.Issue])
	if ref, ok := domain.ParseIssueRef(config.TrackerAzDO, scope, raw); ok {
		raw = ref.Key
	}
	id, err := azdo.ParseID(raw)
	if err != nil {
		return nil // planRun reports bad id
	}
	if p.Key != "" {
		if _, err := store.OpenRun(ctx, c.store, p.Workflow, p.Key); err == nil {
			return nil
		}
	}
	cl, project, err := c.azdoForScope(cfg, scope)
	if err != nil {
		return fmt.Errorf("%w: intake gate for %s#%d: %w (--force skips the gate)", domain.ErrInvalid, scope, id, err)
	}
	actx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	wi, err := cl.GetContext(actx, project, id)
	if err != nil {
		return fmt.Errorf("%w: intake gate for %s#%d: %w (--force skips the gate)", domain.ErrInvalid, scope, id, err)
	}
	openMap, err := c.openAzDORunKeys(ctx)
	if err != nil {
		return err
	}
	open := openAzDORunID(openMap, scope, fmt.Sprint(id))
	if len(p.After) > 0 {
		wi.Blockers = nil
	}
	e := azdo.Eligible(wi, azdoSkipLabels(cfg, scope), open)
	if !e.Eligible {
		return fmt.Errorf("%w: %s#%d is not eligible: %s (--force starts it anyway)", domain.ErrInvalid, scope, id, e.Reason)
	}
	return nil
}

// linearSkipLabels are the skip_labels of the linear_issue_no_run signals
// for key's team: the labels the pack's linear_skip_labels names.
func linearSkipLabels(cfg *config.Config, key string) []string {
	team, _ := linear.Team(key)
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

// startRun is run start for the RPC and for run: triggers. extra is added
// to the run ticket's meta (the trigger link); steps do not get it.
func (c *Controller) startRun(ctx context.Context, cfg *config.Config, sc scope, p rpc.RunStartParams, extra map[string]any) (any, error) {
	start, err := c.prepareRun(ctx, cfg, sc, p)
	if err != nil {
		return nil, err
	}
	// Serialize starts so two starts with one key cannot both miss.
	c.runMu.Lock()
	defer c.runMu.Unlock()
	if p.Key != "" {
		t, err := store.OpenRun(ctx, c.store, p.Workflow, p.Key)
		if err == nil {
			res, err := c.runResult(ctx, t)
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
	g, err := c.buildRun(cfg, start, extra, "")
	if err != nil {
		return nil, err
	}
	out, err := c.store.Apply(ctx, sc.actor, g)
	if err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "run started", "run", out[0].ID, "workflow", p.Workflow, "key", p.Key, "steps", len(out)-1)
	c.kickHooks()
	return rpc.RunResult{Run: out[0], Steps: out[1:]}, nil
}

// prepareRun completes intake and title reads before the caller takes runMu.
func (c *Controller) prepareRun(ctx context.Context, cfg *config.Config, sc scope, p rpc.RunStartParams) (workflow.RunPlan, error) {
	plan, err := c.planRun(ctx, cfg, sc, p)
	if err != nil {
		return workflow.RunPlan{}, err
	}
	plan.Title, err = c.planTitle(ctx, cfg, plan.Workflow, plan.Vars, p)
	return plan, err
}

// planRun checks placement, project scope, dependencies and intake.
func (c *Controller) planRun(ctx context.Context, cfg *config.Config, sc scope, p rpc.RunStartParams) (workflow.RunPlan, error) {
	requester, err := c.requester(ctx, sc, p.RequestedBy)
	if err != nil {
		return workflow.RunPlan{}, err
	}
	start := workflow.Start{Name: p.Workflow, RequestedProject: p.Project, Key: p.Key, Supplied: p.Vars, Inputs: p.Inputs, After: p.After, RequestedBy: requester}
	plan, err := workflow.PlanRun(cfg, start, resolvePlacement, func(project string) error {
		if !sc.sees(project) {
			return sc.notIn(project)
		}
		return nil
	})
	if err != nil {
		return workflow.RunPlan{}, err
	}
	for _, id := range p.After {
		t, err := c.store.Get(ctx, id)
		if err != nil {
			return workflow.RunPlan{}, fmt.Errorf("after %s: %w", id, err)
		}
		if !sc.sees(t.Project) {
			return workflow.RunPlan{}, fmt.Errorf("after %s: %w", id, sc.notIn(t.Project))
		}
	}
	if err := c.intakeRun(ctx, cfg, plan); err != nil {
		return workflow.RunPlan{}, err
	}
	return plan, nil
}

// requester is who a run is for. A Desk user is its own requester and may
// not start runs for someone else. A session passes on the requester of
// the ticket it holds, so follow-up runs stay attributed. Other admin
// callers (CLI, integrations) name one or none.
func (c *Controller) requester(ctx context.Context, sc scope, asked string) (string, error) {
	asked = strings.TrimSpace(asked)
	if asked != "" {
		if err := rpc.ValidActor(asked); err != nil {
			return "", fmt.Errorf("requested_by: %w", err)
		}
	}
	if sc.user != "" {
		if asked != "" && asked != sc.user {
			return "", forbidden("%s cannot start a run for %s", sc.actor, asked)
		}
		return sc.user, nil
	}
	if sc.session == "" {
		return asked, nil
	}
	if asked != "" {
		return "", forbidden("a session's runs take the requester of its ticket")
	}
	held, err := c.store.List(ctx, store.Filter{Holder: sc.session, Status: domain.StatusInProgress})
	if err != nil {
		return "", err
	}
	for _, t := range held {
		if u := domain.RequesterOf(t.Meta); u != "" {
			return u, nil
		}
	}
	return "", nil
}

// buildRun allocates ticket IDs without committing the graph.
func (c *Controller) buildRun(cfg *config.Config, plan workflow.RunPlan, extra map[string]any, parent string) (store.Graph, error) {
	graph, err := plan.Build(cfg, c.store.NewID, extra, parent)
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
func (c *Controller) gateSteps(ctx context.Context, runID string) []domain.Ticket {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	for range 64 { // bound: each pass finishes at least one step
		steps, err := store.Children(ctx, c.store, runID)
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
				if _, err := c.store.Update(ctx, "controller", d.ID, store.Update{DeferUntil: &zero}); err != nil {
					c.log.ErrorContext(ctx, "open gated step", "step", d.ID, "err", err)
					return nil
				}
				c.log.InfoContext(ctx, "gated step opened", "run", runID, "step", d.Name)
			} else {
				if _, err := store.Close(ctx, c.store, "controller", d.ID, nil, domain.StepSkipped); err != nil {
					c.log.ErrorContext(ctx, "skip step", "step", d.ID, "err", err)
					return nil
				}
				_, _ = store.AddComment(ctx, c.store, "controller", d.ID, fmt.Sprintf("Skipped: step %s outcome %q, wanted %q.",
					d.Source, d.Outcome, d.Want))

				c.log.InfoContext(ctx, "step skipped", "run", runID, "step", d.Name)
			}
		}
	}
	return nil
}

// runResult loads the run's steps and outstanding resource waits.
func (c *Controller) runResult(ctx context.Context, run domain.Ticket) (rpc.RunResult, error) {
	steps, err := store.Children(ctx, c.store, run.ID)
	if err != nil {
		return rpc.RunResult{}, err
	}
	waits, err := c.runWaits(ctx, steps)
	if err != nil {
		return rpc.RunResult{}, err
	}
	return rpc.RunResult{Run: run, Steps: steps, Waits: waits}, nil
}

// loadRun reads an internal run reference. RPCs use getRun to check scope first.
func (c *Controller) loadRun(ctx context.Context, id string) (domain.Ticket, domain.RunFields, error) {
	return workflow.TicketSource(c.store.Get).LoadRun(ctx, id)
}

// getRun loads a run the caller may see.
func (c *Controller) getRun(ctx context.Context, sc scope, id string) (domain.Ticket, domain.RunFields, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return t, domain.RunFields{}, err
	}
	if t.Kind != domain.KindRun {
		return t, domain.RunFields{}, fmt.Errorf("%w: %s is a %s, not a run", domain.ErrInvalid, id, t.Kind)
	}
	if !sc.sees(t.Project) {
		return t, domain.RunFields{}, sc.notIn(t.Project)
	}
	f, err := domain.DecodeFields[domain.RunFields](t)
	return t, f, err
}

// runShow includes tracker links and PR state for a visible run.
func (c *Controller) runShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	t, _, err := c.getRun(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	result, err := c.runResult(ctx, t)
	if err != nil {
		return result, err
	}
	result.Links, result.PRState, err = c.runLinks(ctx, t, result.Steps)
	return result, err
}

// runList returns the newest runs visible in the requested scope.
func (c *Controller) runList(ctx context.Context, sc scope, p rpc.RunListParams) (any, error) {
	project, projects, err := sc.listProject(p.Project)
	if err != nil {
		return nil, err
	}
	f := store.Filter{Kind: domain.KindRun, Project: project, Projects: projects, State: p.State, Workflow: p.Workflow, Key: p.Key, Order: store.OrderNewest, Limit: p.Limit}
	if p.RequestedBy != "" {
		f.Meta = []store.MetaMatch{{Pack: domain.MetaRequester, Key: "user", Value: p.RequestedBy}}
	}
	if p.State == runListOpen {
		// Running and needs_human runs are the ones not yet closed.
		f.State = ""
		f.Statuses = []domain.Status{domain.StatusOpen, domain.StatusInProgress}
	}
	return c.store.List(ctx, f)
}

// runListOpen is the RunListParams.State that selects every run not done or
// cancelled (#1353).
const runListOpen = "open"

// writeRunFields commits a decision about one snapshot, never a newer run.
func (c *Controller) writeRunFields(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields, comment string) (domain.Ticket, error) {
	b, err := json.Marshal(f)
	if err != nil {
		return t, err
	}
	return c.store.Update(ctx, actor, t.ID, store.Update{Fields: b, Comment: comment, IfRevision: t.Revision})
}

// setRunState writes fields.state, closing the run with resolution when
// it is not empty.
func (c *Controller) setRunState(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields, state, resolution string) (domain.Ticket, error) {
	f.State = state
	if state != domain.RunNeedsHuman {
		f.HookError = "" // the hook failure no longer holds the run
	}
	t, err := c.writeRunFields(ctx, actor, t, f, "")
	if err != nil {
		return t, err
	}
	c.waits.Subjects(workflow.RunSubject(t.ID))
	if state == domain.RunNeedsHuman {
		c.recordRunFinding(ctx, t, f)
	}
	if resolution == "" {
		if state == domain.RunRunning {
			// A resumed run no longer needs its earlier escalations (JOB-195).
			c.settleEscalations(ctx, t.ID)
		}
		return t, nil
	}
	t, err = store.Close(ctx, c.store, actor, t.ID, nil, resolution)
	if err == nil {
		c.removeRunDir(t.ID)
		c.settleEscalations(ctx, t.ID)
	}
	return t, err
}

// runCancel closes the run and its steps before reconciling its batch.
func (c *Controller) runCancel(ctx context.Context, sc scope, p rpc.RunCancelParams) (any, error) {
	res, err := c.cancelRun(ctx, sc, p)
	if err == nil {
		c.runChanged(ctx, p.ID)
	}
	return res, err
}

func (c *Controller) cancelRun(ctx context.Context, sc scope, p rpc.RunCancelParams) (any, error) {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	t, f, err := c.getRun(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: run %s", domain.ErrClosed, t.ID)
	}
	// The reason first: a failed cancel keeps it, and a run closed by the
	// cancel can take no comment.
	if reason := strings.TrimSpace(p.Reason); reason != "" {
		c.redactWrite(sc, "comment on", t.ID, &reason)
		if _, err := store.AddComment(ctx, c.store, sc.actor, t.ID, "Cancelled: "+reason); err != nil {
			return nil, err
		}
	}
	steps, err := store.Children(ctx, c.store, t.ID)
	if err != nil {
		return nil, err
	}
	for _, s := range steps {
		if s.Status == domain.StatusClosed {
			continue
		}
		// Administrative close: a session holding the step loses it.
		if _, err := store.Close(ctx, c.store, sc.actor, s.ID, nil, domain.RunCancelled); err != nil {
			return nil, err
		}
	}
	if _, err := c.setRunState(ctx, sc.actor, t, f, domain.RunCancelled, domain.RunCancelled); err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "run cancelled", "run", t.ID, "by", sc.actor)
	return c.currentRunResult(ctx, t.ID)
}

func (c *Controller) currentRunResult(ctx context.Context, id string) (any, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return c.runResult(ctx, t)
}

// runResume retries work, then notifies the batch and hook worker.
func (c *Controller) runResume(ctx context.Context, sc scope, p rpc.RunResumeParams) (any, error) {
	res, err := c.resumeSteps(ctx, sc, p)
	if err == nil {
		c.runChanged(ctx, p.ID)
		c.kickHooks()
	}
	return res, err
}

// resumeSteps retries a hook or step under the run lock without notifying its parent.
func (c *Controller) resumeSteps(ctx context.Context, sc scope, p rpc.RunResumeParams) (any, error) {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	t, f, err := c.getRun(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: run %s", domain.ErrClosed, t.ID)
	}
	// A run of a workflow that follows the live callbacks, stranded before
	// that was the default, moves to them here; --repin then has nothing left.
	if t, f, err = c.followLiveLocked(ctx, t, f); err != nil {
		return nil, err
	}
	if p.Repin {
		// It swaps the code and authority the run executes under.
		if !sc.isAdmin() {
			return nil, forbidden("run resume --repin needs admin")
		}
		if t, f, err = c.repinRun(ctx, sc.actor, t, f); err != nil {
			return nil, err
		}
	}
	if p.Step == "" && f.Automation != nil && f.State == domain.RunNeedsHuman {
		resumed, err := c.resumeHook(ctx, sc.actor, t, f)
		if err != nil {
			return nil, err
		}
		if !resumed {
			if resumed, err = c.recompleteRun(ctx, sc.actor, t, f); err != nil {
				return nil, err
			}
		}
		if resumed {
			return c.currentRunResult(ctx, t.ID)
		}
	}
	steps, err := store.Children(ctx, c.store, t.ID)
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
		c.recordReviewFinding(ctx, sc, *step)
	}
	if step.Status == domain.StatusClosed || (step.Status == domain.StatusOpen && sf.Failures > 0) {
		// A failed attempt or a rejected result goes to the retry pool.
		c.escalatePool(ctx, c.config(), step, "resumed by "+sc.actor)
	}
	if step.Status == domain.StatusClosed {
		if _, err := c.store.Update(ctx, sc.actor, step.ID, store.Update{Reopen: true}); err != nil {
			return nil, err
		}
	}
	if _, err := c.store.Update(ctx, sc.actor, step.ID, store.Update{Fields: b}); err != nil {
		return nil, err
	}
	if f.State != domain.RunRunning {
		if _, err := c.setRunState(ctx, sc.actor, t, f, domain.RunRunning, ""); err != nil {
			return nil, err
		}
	}
	_, _ = store.AddComment(ctx, c.store, sc.actor, step.ID, fmt.Sprintf("Resumed by %s; failures and review rounds reset.", sc.actor))
	c.log.InfoContext(ctx, "run resumed", "run", t.ID, "step", sf.Step, "by", sc.actor)
	return c.currentRunResult(ctx, t.ID)
}

// recompleteRun resumes a needs_human callback run whose steps all
// finished and that has no failed invocation to retry: it forgets the
// last finished step's completion and sets the run running, so the next
// hook drain runs on_step_completed for that step again (#1246). It
// reports false when a step is unfinished, which plain resume handles.
// The caller holds runMu.
func (c *Controller) recompleteRun(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields) (bool, error) {
	steps, err := store.Children(ctx, c.store, t.ID)
	if err != nil {
		return false, err
	}
	f, last, err := workflow.Recomplete(f, steps)
	if err != nil || last == "" {
		return false, err
	}
	if _, err := c.setRunState(ctx, actor, t, f, domain.RunRunning, ""); err != nil {
		return false, err
	}
	_, _ = store.AddComment(ctx, c.store, actor, t.ID, fmt.Sprintf("Resumed by %s: every step finished, so on_step_completed runs again for %s.", actor, last))
	return true, nil
}

// completeRun closes a running run done once every step is closed done
// or skipped.
// Called after a step closes and on each tick (a close by another path,
// or a controller restart between the two writes, is caught there).
func (c *Controller) completeRun(ctx context.Context, runID string) {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	t, f, err := c.loadRun(ctx, runID)
	if err != nil || t.Kind != domain.KindRun || t.Status == domain.StatusClosed || f.State != domain.RunRunning || f.Automation != nil {
		return
	}
	steps, err := store.Children(ctx, c.store, runID)
	if err != nil || workflow.RunDecision(f, steps) != domain.RunDone {
		return
	}
	if _, err := c.setRunState(ctx, "controller", t, f, domain.RunDone, "done"); err != nil {
		c.log.ErrorContext(ctx, "complete run", "run", runID, "err", err)
		return
	}
	c.log.InfoContext(ctx, "run done", "run", runID, "workflow", f.Workflow)
}

// sweepRuns completes or escalates running runs and repairs escalations
// for needs_human runs, then sets the needs_human gauge. The tick kicks
// the hooks after it and sweeps batches after that, so each run's own
// batch event and kick (reconcileParents) would only repeat them.
func (c *Controller) sweepRuns(ctx context.Context, cfg *config.Config) {
	if c.metricsServing {
		defer c.recordRunGauges(ctx, cfg)
	}
	c.sweepRunDirs()
	for _, state := range []string{domain.RunRunning, domain.RunNeedsHuman} {
		runs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun, State: state, Order: store.OrderNewest})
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
func (c *Controller) checkRunBatch(ctx context.Context, cfg *config.Config, runs []domain.Ticket) {
	checks := workflow.RunsToCheck(runs, func(ids []string) ([]domain.Ticket, error) {
		return c.store.List(ctx, store.Filter{ParentIDs: ids, Order: store.OrderIndex, Limit: store.NoLimit})
	})
	for _, id := range checks {
		c.reconcileRun(ctx, cfg, id)
	}
}

// stepEvent runs after a call that may have counted a step failure.
func (c *Controller) stepEvent(ctx context.Context, cfg *config.Config, step domain.Ticket) {
	if step.Kind != domain.KindStep || step.ParentID == "" {
		return
	}
	c.reconcileParents(ctx, cfg, step.ParentID)
}

// stepEvents is stepEvent for ticket ids (release-all and lease sweep).
func (c *Controller) stepEvents(ctx context.Context, cfg *config.Config, ids []string) {
	for _, id := range ids {
		if t, err := c.store.Get(ctx, id); err == nil {
			c.stepEvent(ctx, cfg, t)
		}
	}
}

// reconcileParents drains the parent chain before returning to the caller. Each level has at most
// one parent. Sweeps reconcile each level separately and kick hooks once per pass.
func (c *Controller) reconcileParents(ctx context.Context, cfg *config.Config, runID string) {
	run := c.reconcileRun(ctx, cfg, runID)
	c.reconcileParentBatch(ctx, run)
	c.kickHooks()
}

// runChanged refreshes the parent batch after a run command decides the run state.
func (c *Controller) runChanged(ctx context.Context, runID string) {
	if run, err := c.store.Get(ctx, runID); err == nil {
		c.reconcileParentBatch(ctx, run)
	}
}

func (c *Controller) reconcileParentBatch(ctx context.Context, run domain.Ticket) {
	if run.ParentID != "" {
		c.reconcileBatch(ctx, run.ParentID)
	}
}

// reconcileRun is reconcileParents without the batch event and hook kick (the
// tick does those once after sweeping every run). It reads the run and its
// steps once and returns the run (zero when unreadable). escalateRun and
// completeRun re-read under runMu before writing, so they run only when
// this snapshot says there is work. A stale snapshot is safe: the writers
// decide on fresh reads, and a missed change is caught by the next event
// or tick.
func (c *Controller) reconcileRun(ctx context.Context, cfg *config.Config, runID string) domain.Ticket {
	// Gated steps are decided first: a skip may finish the run.
	steps := c.gateSteps(ctx, runID)
	run, err := c.store.Get(ctx, runID)
	if err != nil {
		return domain.Ticket{}
	}
	if steps == nil {
		if steps, err = store.Children(ctx, c.store, runID); err != nil {
			return run
		}
	}
	c.escalateFailedSteps(ctx, cfg, steps)
	if run.Kind != domain.KindRun || run.Status == domain.StatusClosed {
		return run
	}
	f, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil {
		return run
	}
	switch workflow.RunDecision(f, steps) {
	case domain.RunNeedsHuman:
		c.escalateRun(ctx, cfg, runID)
	case domain.RunDone:
		c.completeRun(ctx, runID)
	}
	return run
}
