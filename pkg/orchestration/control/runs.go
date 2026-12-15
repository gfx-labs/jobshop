package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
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
	w, ok := c.config().Workflows[p.Workflow]
	if !ok || w.Tracker != config.TrackerLinear || w.Issue == "" || w.PR != "" {
		return nil // planRun reports an unknown workflow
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
	cl, err := c.linearClient(key)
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
			if strings.EqualFold(metaString(r.Meta, "linear", "issue"), key) {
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
func (c *Controller) linearSkipLabels(key string) []string {
	team, _ := linear.Team(key)
	cfg := c.config()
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
	g, err := c.buildRun(cfg, start.plan, start.params, extra, "")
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

type preparedRun struct {
	params rpc.RunStartParams
	plan   runPlan
}

// Intake and title reads must finish before the caller takes runMu.
func (c *Controller) prepareRun(ctx context.Context, cfg *config.Config, sc scope, p rpc.RunStartParams) (preparedRun, error) {
	plan, err := c.planRun(ctx, cfg, sc, p)
	if err != nil {
		return preparedRun{}, err
	}
	p.Title, err = c.planTitle(ctx, cfg, plan.w, plan.vars, p)
	return preparedRun{params: p, plan: plan}, err
}

// runPlan is a validated run start: workflow, project, filled vars and meta.
type runPlan struct {
	w    config.Workflow
	proj string
	vars map[string]any
	meta json.RawMessage
	// placements are the resolved placements by step index (#409).
	placements map[int]*domain.StepPlacement
	hookDigest string
	hookScope  *domain.RunScope
}

// planRun checks p against the config and the caller's scope.
func (c *Controller) planRun(ctx context.Context, cfg *config.Config, sc scope, p rpc.RunStartParams) (runPlan, error) {
	w, ok := cfg.Workflows[p.Workflow]
	if !ok {
		return runPlan{}, fmt.Errorf("%w: unknown workflow %q", domain.ErrInvalid, p.Workflow)
	}
	vars := map[string]any{}
	maps.Copy(vars, w.PackVars)
	maps.Copy(vars, p.Inputs)
	for k, v := range p.Vars {
		if !slices.Contains(w.Vars, k) {
			return runPlan{}, fmt.Errorf("%w: workflow %s has no var %q (vars: %v)", domain.ErrInvalid, p.Workflow, k, w.Vars)
		}
		// An empty issue or PR var renders "Implement #" with no issue to
		// work, and its key (issue-) joins every later empty start to one
		// broken run (#496). Other vars may be empty (a finding's detail).
		if (k == w.Issue || k == w.PR) && strings.TrimSpace(v) == "" {
			return runPlan{}, fmt.Errorf("%w: workflow %s var %s is empty", domain.ErrInvalid, p.Workflow, k)
		}
		vars[k] = v
	}
	for _, k := range w.Vars {
		if _, ok := vars[k]; !ok {
			return runPlan{}, fmt.Errorf("%w: workflow %s needs var %s (--var %s=...)", domain.ErrInvalid, p.Workflow, k, k)
		}
	}
	// A step pool may name a run var (#384): resolve every one before
	// any ticket exists, so a bad pool fails the start.
	w.Steps = slices.Clone(w.Steps)
	placements := map[int]*domain.StepPlacement{}
	for i, s := range w.Steps {
		if s.Placement != nil {
			// Placement (#409): the step starts on its top option.
			sp, err := resolvePlacement(cfg, &w, s.Placement, vars)
			if err != nil {
				return runPlan{}, fmt.Errorf("%w: workflow %s step %s: %w", domain.ErrInvalid, p.Workflow, s.ID, err)
			}
			placements[i] = sp
			w.Steps[i].Pool = sp.Options[0].Pool
			w.Steps[i].NeedsResources = sp.Options[0].Resources
			continue
		}
		if s.Auto() && s.Pool == "" {
			continue
		}
		name, err := cfg.ResolvePool(&w, s.Pool, vars)
		if err == nil && strings.Contains(s.Pool, "{{") {
			// A run var routed the step: keep it in the workflow's own
			// pack instance (#880).
			err = cfg.CheckInstancePool(p.Workflow, name)
		}
		if err != nil {
			return runPlan{}, fmt.Errorf("%w: workflow %s step %s: %w", domain.ErrInvalid, p.Workflow, s.ID, err)
		}
		w.Steps[i].Pool = name
		if s.RetryPool != "" {
			rp, err := cfg.ResolvePool(&w, s.RetryPool, vars)
			if err != nil {
				return runPlan{}, fmt.Errorf("%w: workflow %s step %s retry_pool: %w", domain.ErrInvalid, p.Workflow, s.ID, err)
			}
			if rp == name {
				rp = ""
			}
			w.Steps[i].RetryPool = rp
		}
		// Resource keys too (#400): an unknown resource fails the start.
		rs, err := cfg.ResolveResources(&w, s.NeedsResources, vars)
		if err != nil {
			return runPlan{}, fmt.Errorf("%w: workflow %s step %s: %w", domain.ErrInvalid, p.Workflow, s.ID, err)
		}
		w.Steps[i].NeedsResources = rs
	}
	// Steps live in their pools' projects; the run goes with the first.
	proj := w.Project
	if len(w.Steps) > 0 {
		proj = stepProject(cfg, w.Steps[0])
	}
	if proj == "" {
		proj = cfg.DefaultProject
	}
	if p.Project != "" && p.Project != proj {
		return runPlan{}, fmt.Errorf("%w: workflow %s runs in project %s", domain.ErrInvalid, p.Workflow, proj)
	}
	if !sc.admin && sc.project != proj {
		return runPlan{}, forbidden("session is scoped to project %s", sc.project)
	}
	meta, err := runMeta(w, vars)
	if err != nil {
		return runPlan{}, err
	}
	for _, id := range p.After {
		t, err := c.store.Get(ctx, id)
		if err != nil {
			return runPlan{}, fmt.Errorf("after %s: %w", id, err)
		}
		if !sc.admin && t.Project != sc.project {
			return runPlan{}, forbidden("after %s: session is scoped to project %s", id, sc.project)
		}
	}
	plan := runPlan{w: w, proj: proj, vars: vars, meta: meta, placements: placements}
	if w.OnStart != "" {
		plan.hookDigest = cfg.HookRunPins[p.Workflow]
		plan.hookScope = cfg.HookScope("workflows." + p.Workflow)
	}
	if err := c.intakeRun(ctx, cfg, plan); err != nil {
		return runPlan{}, err
	}
	return plan, nil
}

// buildRun returns the run ticket (first), its steps in order and their
// edges, without writing. parent is the run's parent_id (a batch, or "").
func (c *Controller) buildRun(cfg *config.Config, plan runPlan, p rpc.RunStartParams, extra map[string]any, parent string) (store.Graph, error) {
	w, proj, vars, meta := plan.w, plan.proj, plan.vars, plan.meta
	var g store.Graph
	runID, err := c.store.NewID(proj)
	if err != nil {
		return g, err
	}
	pack := ""
	if s := cfg.Sources["workflows."+p.Workflow]; len(s) > 0 {
		pack = s[0]
	}
	inputs := maps.Clone(p.Inputs)
	if w.OnStart != "" {
		inputs = maps.Clone(vars)
	}
	fields := domain.RunFields{Workflow: p.Workflow, Pack: pack, Vars: p.Vars, Inputs: inputs, Key: p.Key, State: domain.RunRunning}
	if w.OnStart != "" {
		fields.Automation = &domain.RunAutomation{OnStart: w.OnStart, OnStepCompleted: w.OnStepCompleted, Digest: plan.hookDigest, Scope: plan.hookScope, After: p.After}
	}
	rf, err := json.Marshal(fields)
	if err != nil {
		return g, err
	}
	title := p.Title
	if title == "" {
		title = "Run " + p.Workflow
		if p.Key != "" {
			title += " " + p.Key
		}
	}
	runMetaJSON, err := mergeRunMeta(meta, extra)
	if err != nil {
		return g, err
	}
	g.Tickets = []store.NewTicket{{ID: runID, Project: proj, Kind: domain.KindRun, Title: title, ParentID: parent, Fields: rf, Meta: runMetaJSON}}
	if w.OnStart != "" {
		for _, after := range p.After {
			g.Edges = append(g.Edges, domain.Edge{From: runID, To: after, Kind: domain.EdgeBlocks})
		}
	}
	stepIDs := map[string]string{} // workflow step id -> ticket id
	for i, s := range w.Steps {
		title, err := w.Render(s.Title, vars)
		if err != nil {
			return g, fmt.Errorf("%w: step %s title: %w", domain.ErrInvalid, s.ID, err)
		}
		body, err := w.Render(s.Prompt, vars)
		if err != nil {
			return g, fmt.Errorf("%w: step %s prompt: %w", domain.ErrInvalid, s.ID, err)
		}
		project := stepProject(cfg, s)
		id, err := c.store.NewID(project)
		if err != nil {
			return g, err
		}
		stepF := domain.StepFields{
			Run: runID, Step: s.ID, Index: i, Retries: s.RetryLimit(), Resources: s.NeedsResources, Needs: w.StepNeeds(i), Placement: plan.placements[i], RetryPool: s.RetryPool,
			OnRequestChanges: w.RequestChangesTarget(i), MaxReviewRounds: s.MaxReviewRounds,
		}
		pool := s.Pool
		if s.Auto() {
			// No pool on the ticket: no session may claim it; the
			// controller runs it (#396).
			stepF.Type, pool = s.Type, ""
		}
		nt := store.NewTicket{
			ID: id, Project: project, Title: title, Body: body, Pool: pool, Meta: meta,
		}
		if s.When != nil {
			// Held until checkRun decides: open it, or close it skipped.
			stepF.When = &domain.StepWhen{Step: s.When.Step, Outcome: s.When.Outcome}
			nt.DeferUntil = gateHold
		}
		if err := appendStep(&g, nt, stepF, stepIDs, p.After); err != nil {
			return store.Graph{}, err
		}
	}
	return g, nil
}

func mergeRunMeta(meta json.RawMessage, extra map[string]any) (json.RawMessage, error) {
	if extra == nil {
		return meta, nil
	}
	m := map[string]any{}
	if len(meta) > 0 {
		if err := json.Unmarshal(meta, &m); err != nil {
			return nil, err
		}
	}
	maps.Copy(m, extra)
	return json.Marshal(m)
}

// Static and callback steps enter the graph with all blockers. Only root
// steps inherit the run's outside dependencies (#149).
func appendStep(g *store.Graph, nt store.NewTicket, f domain.StepFields, ids map[string]string, after []string) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	nt.Kind, nt.ParentID, nt.Fields = domain.KindStep, f.Run, data
	g.Tickets = append(g.Tickets, nt)
	for _, need := range f.Needs {
		target := ids[need]
		if target == "" {
			return fmt.Errorf("step %s needs unknown or later step %s", f.Step, need)
		}
		g.Edges = append(g.Edges, domain.Edge{From: nt.ID, To: target, Kind: domain.EdgeBlocks})
	}
	if len(f.Needs) == 0 {
		for _, id := range after {
			g.Edges = append(g.Edges, domain.Edge{From: nt.ID, To: id, Kind: domain.EdgeBlocks})
		}
	}
	ids[f.Step] = nt.ID
	return nil
}

// stepProject is the step's pool's project, or the default project for
// a command or http step with no pool.
func stepProject(cfg *config.Config, s config.Step) string {
	if p, ok := cfg.Pools[s.Pool]; ok {
		return p.Project
	}
	return cfg.DefaultProject
}

// gateHold is the defer_until of a step with a when condition until its
// needs finish (#385): far enough out that nothing claims it, and inside
// int64 nanoseconds (JOB-58).
var gateHold = time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC)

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
		byID := map[string]domain.Ticket{}
		fields := map[string]domain.StepFields{}
		for _, s := range steps {
			if f, err := domain.DecodeFields[domain.StepFields](s); err == nil {
				byID[f.Step], fields[f.Step] = s, f
			}
		}
		acted := false
		for name, f := range fields {
			s := byID[name]
			if f.When == nil || s.Status == domain.StatusClosed || !s.DeferUntil.Equal(gateHold) {
				continue
			}
			ready := true
			for _, n := range f.Needs {
				if !domain.StepFinished(byID[n]) {
					ready = false
				}
			}
			if !ready {
				continue
			}
			gate := byID[f.When.Step]
			if gate.Resolution == "done" && fields[f.When.Step].Outcome == f.When.Outcome {
				var zero time.Time
				if _, err := c.store.Update(ctx, "controller", s.ID, store.Update{DeferUntil: &zero}); err != nil {
					c.log.ErrorContext(ctx, "open gated step", "step", s.ID, "err", err)
					return nil
				}
				c.log.InfoContext(ctx, "gated step opened", "run", runID, "step", name)
			} else {
				if _, err := store.Close(ctx, c.store, "controller", s.ID, nil, domain.StepSkipped); err != nil {
					c.log.ErrorContext(ctx, "skip step", "step", s.ID, "err", err)
					return nil
				}
				_, _ = store.AddComment(ctx, c.store, "controller", s.ID, fmt.Sprintf("Skipped: step %s outcome %q, wanted %q.",
					f.When.Step, fields[f.When.Step].Outcome, f.When.Outcome))

				c.log.InfoContext(ctx, "step skipped", "run", runID, "step", name)
			}
			acted = true
		}
		if !acted {
			return steps
		}
	}
	return nil
}

// runMeta is meta.github = {repo, issue|pr} when the workflow names an
// issue or pr var (#183). A numeric value is stored as a number.
func runMeta(w config.Workflow, vars map[string]any) (json.RawMessage, error) {
	key, name := "issue", w.Issue
	if w.PR != "" {
		key, name = "pr", w.PR
	}
	if name == "" {
		return nil, nil
	}
	if w.Tracker == config.TrackerLinear {
		if w.LinearWorkspace == "" {
			return nil, fmt.Errorf("%w: workflow has tracker linear but no linear_workspace (set the pack's linear_workspace var)", domain.ErrInvalid)
		}
		// The issue is a Linear key; meta.github keeps only the code repo,
		// so GitHub readers (subscriptions, issue_no_run) do not take
		// ENG-123 for a GitHub issue (#201).
		key := strings.ToUpper(strings.TrimSpace(fmt.Sprint(vars[name])))
		if !linear.KeyPattern.MatchString(key) {
			return nil, fmt.Errorf("%w: %s %q is not a Linear issue key like ENG-123", domain.ErrInvalid, name, key)
		}
		lm := map[string]any{"workspace": w.LinearWorkspace, "issue": key}
		// Who questions and escalations mention on the issue (#293).
		if h, _ := w.PackVars["linear_human"].(string); strings.TrimSpace(h) != "" {
			lm["human"] = strings.TrimSpace(h)
		}
		return json.Marshal(map[string]map[string]any{
			"linear": lm,
			"github": {"repo": w.Repo},
		})
	}
	var ref any = strings.TrimPrefix(fmt.Sprint(vars[name]), "#")
	if n, err := strconv.Atoi(ref.(string)); err == nil {
		ref = n
	}
	return json.Marshal(map[string]map[string]any{"github": {"repo": w.Repo, key: ref}})
}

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
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return t, domain.RunFields{}, err
	}
	f, err := domain.DecodeFields[domain.RunFields](t)
	return t, f, err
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
	if !sc.admin && t.Project != sc.project {
		return t, domain.RunFields{}, forbidden("session is scoped to project %s", sc.project)
	}
	f, err := domain.DecodeFields[domain.RunFields](t)
	return t, f, err
}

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

func (c *Controller) runList(ctx context.Context, sc scope, p rpc.RunListParams) (any, error) {
	if !sc.admin {
		p.Project = sc.project
	}
	f := store.Filter{Kind: domain.KindRun, Project: p.Project, State: p.State, Workflow: p.Workflow, Key: p.Key, Order: store.OrderNewest, Limit: p.Limit}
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
	c.wakeWaitsSubjects(workflow.RunSubject(t.ID))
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

func (c *Controller) runCancel(ctx context.Context, sc scope, p rpc.RunCancelParams) (any, error) {
	res, err := c.cancelRun(ctx, sc, p)
	if err == nil {
		c.runBatchEvent(ctx, p.ID)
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

func (c *Controller) runResume(ctx context.Context, sc scope, p rpc.RunResumeParams) (any, error) {
	res, err := c.resumeRun(ctx, sc, p)
	if err == nil {
		c.runBatchEvent(ctx, p.ID)
		c.kickHooks()
	}
	return res, err
}

func (c *Controller) resumeRun(ctx context.Context, sc scope, p rpc.RunResumeParams) (any, error) {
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
		if err := requireAdmin(sc, "run resume --repin"); err != nil {
			return nil, err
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
	var step *domain.Ticket
	var sf domain.StepFields
	for i := range steps {
		sf, err = domain.DecodeFields[domain.StepFields](steps[i])
		if err != nil {
			return nil, err
		}
		done := domain.StepFinished(steps[i])
		if (p.Step != "" && sf.Step == p.Step) || (p.Step == "" && !done) {
			step = &steps[i]
			break
		}
	}
	if step == nil {
		if p.Step != "" {
			return nil, fmt.Errorf("%w: run %s has no step %q", domain.ErrInvalid, t.ID, p.Step)
		}
		return nil, fmt.Errorf("%w: run %s has no unfinished step", domain.ErrInvalid, t.ID)
	}
	sf.Failures = 0
	sf.StructuredOutput = nil
	// A human resume grants a capped reviewer a fresh set of rounds.
	sf.ReviewRounds = 0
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
		if _, err := store.Reopen(ctx, c.store, sc.actor, step.ID); err != nil {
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
	last, lastIndex := "", -1
	for _, s := range steps {
		if s.Kind != domain.KindStep {
			continue
		}
		if !domain.StepFinished(s) {
			return false, nil
		}
		sf, err := domain.DecodeFields[domain.StepFields](s)
		if err != nil {
			return false, err
		}
		if sf.Index > lastIndex {
			last, lastIndex = s.ID, sf.Index
		}
	}
	if last == "" {
		return false, nil
	}
	a := *f.Automation
	a.Completed = maps.Clone(a.Completed)
	delete(a.Completed, last)
	f.Automation = &a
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
	if err != nil || runDecision(f, steps) != domain.RunDone {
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
// batch event and kick (checkRun) would only repeat them.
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
	ids := make([]string, 0, len(runs))
	for _, r := range runs {
		if f, err := domain.DecodeFields[domain.RunFields](r); err == nil && f.State == domain.RunRunning {
			ids = append(ids, r.ID)
		}
	}
	byRun := make(map[string][]domain.Ticket, len(ids))
	var err error
	if len(ids) > 0 {
		var steps []domain.Ticket
		steps, err = c.store.List(ctx, store.Filter{ParentIDs: ids, Order: store.OrderIndex, Limit: store.NoLimit})
		for _, s := range steps {
			byRun[s.ParentID] = append(byRun[s.ParentID], s)
		}
	}
	for _, r := range runs {
		if err != nil || runNeedsCheck(r, byRun[r.ID]) {
			c.checkRunState(ctx, cfg, r.ID)
		}
	}
}

func runNeedsCheck(run domain.Ticket, steps []domain.Ticket) bool {
	f, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil || f.State != domain.RunRunning {
		return true // includes needs_human runs whose escalation may be missing
	}
	return runDecision(f, steps) != "" || slices.ContainsFunc(steps, func(s domain.Ticket) bool {
		return (s.Status != domain.StatusClosed && s.DeferUntil.Equal(gateHold)) || retryAttempt(s) > 0
	})
}

// runDecision is shared by the sweep snapshot and the synchronous step path.
// An empty decision leaves the run alone. Hooks own automated completion.
func runDecision(f domain.RunFields, steps []domain.Ticket) string {
	if f.State == domain.RunNeedsHuman {
		return domain.RunNeedsHuman
	}
	if f.State != domain.RunRunning {
		return ""
	}
	finished := len(steps) > 0 && f.Automation == nil
	for _, step := range steps {
		if domain.StepExhausted(step) {
			return domain.RunNeedsHuman
		}
		finished = finished && domain.StepFinished(step)
	}
	if finished {
		return domain.RunDone
	}
	return ""
}
