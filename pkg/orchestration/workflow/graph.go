package workflow

import (
	"encoding/json"
	"fmt"
	"maps"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// MergeRunMeta overlays the initiating trigger or callback's metadata.
func MergeRunMeta(meta json.RawMessage, extra map[string]any) (json.RawMessage, error) {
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

// PlanStep returns the step's fields and blockers, recording its ID for
// later steps. Only root steps inherit the run's outside dependencies.
func PlanStep(id string, f domain.StepFields, ids map[string]string, after []string) (json.RawMessage, []domain.Edge, error) {
	data, err := json.Marshal(f)
	if err != nil {
		return nil, nil, err
	}
	var edges []domain.Edge
	for _, need := range f.Needs {
		target := ids[need]
		if target == "" {
			return nil, nil, fmt.Errorf("step %s needs unknown or later step %s", f.Step, need)
		}
		edges = append(edges, domain.Edge{From: id, To: target, Kind: domain.EdgeBlocks})
	}
	if len(f.Needs) == 0 {
		for _, target := range after {
			edges = append(edges, domain.Edge{From: id, To: target, Kind: domain.EdgeBlocks})
		}
	}
	ids[f.Step] = id
	return data, edges, nil
}

// Graph describes the tickets to create, in parent-first order, and the
// blockers to add in the same transaction.
type Graph struct {
	Tickets []domain.Ticket
	Edges   []domain.Edge
}

// Build renders a prepared run after the caller's last dedup check.
// Only the run gets extra metadata, never the steps.
func (plan RunPlan) Build(cfg *config.Config, newID func(string) (string, error), extra map[string]any, parent string) (Graph, error) {
	w, proj, vars, meta := plan.Workflow, plan.Project, plan.Vars, plan.Meta
	var g Graph
	runID, err := newID(proj)
	if err != nil {
		return g, err
	}
	pack := ""
	if s := cfg.Sources["workflows."+plan.Name]; len(s) > 0 {
		pack = s[0]
	}
	inputs := maps.Clone(plan.Inputs)
	if w.OnStart != "" {
		inputs = maps.Clone(vars)
	}
	fields := domain.RunFields{Workflow: plan.Name, Pack: pack, Vars: plan.Supplied, Inputs: inputs, Key: plan.Key, State: domain.RunRunning}
	if w.OnStart != "" {
		fields.Automation = &domain.RunAutomation{OnStart: w.OnStart, OnStepCompleted: w.OnStepCompleted, Digest: plan.hookDigest, Scope: plan.hookScope, After: plan.After}
	}
	rf, err := json.Marshal(fields)
	if err != nil {
		return g, err
	}
	title := plan.Title
	if title == "" {
		title = "Run " + plan.Name
		if plan.Key != "" {
			title += " " + plan.Key
		}
	}
	runMetaJSON, err := MergeRunMeta(meta, extra)
	if err != nil {
		return g, err
	}
	g.Tickets = []domain.Ticket{{ID: runID, Project: proj, Kind: domain.KindRun, Title: title, ParentID: parent, Fields: rf, Meta: runMetaJSON}}
	if w.OnStart != "" {
		for _, after := range plan.After {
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
		id, err := newID(project)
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
		nt := domain.Ticket{
			ID: id, Project: project, Title: title, Body: body, Pool: pool, Meta: meta,
		}
		if s.When != nil {
			// Held until reconcileParents decides: open it, or close it skipped.
			stepF.When = &domain.StepWhen{Step: s.When.Step, Outcome: s.When.Outcome}
			nt.DeferUntil = GateHold()
		}
		data, edges, err := PlanStep(nt.ID, stepF, stepIDs, plan.After)
		if err != nil {
			return Graph{}, err
		}
		nt.Kind, nt.ParentID, nt.Fields = domain.KindStep, runID, data
		g.Tickets = append(g.Tickets, nt)
		g.Edges = append(g.Edges, edges...)
	}
	return g, nil
}
