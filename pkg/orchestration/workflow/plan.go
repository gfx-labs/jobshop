package workflow

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/azdo"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// Start identifies the requested run before pack defaults and placement.
type Start struct {
	Name, RequestedProject, Key string
	Supplied                    map[string]string
	Inputs                      map[string]any
	After                       []string
	// RequestedBy is the person the run is for: meta.requester.user on the
	// run and its steps, and the requested_by template var.
	RequestedBy string
}

// RunPlan resolves the workflow without mutating the shared config.
type RunPlan struct {
	Start
	Title      string
	Workflow   config.Workflow
	Project    string
	Vars       map[string]any
	Meta       json.RawMessage
	placements map[int]*domain.StepPlacement
	hookDigest string
	hookScope  *domain.RunScope
}

// Placement resolves the available options for a step, in preference order.
type Placement func(*config.Config, *config.Workflow, *config.Placement, map[string]any) (*domain.StepPlacement, error)

// PlanRun resolves variables, projects, resources and hook pins before any
// tickets exist. Authorization precedes tracker metadata validation.
func PlanRun(cfg *config.Config, start Start, resolvePlacement Placement, authorize func(string) error) (RunPlan, error) {
	workflowName := start.Name
	w, ok := cfg.Workflows[workflowName]
	if !ok {
		return RunPlan{}, fmt.Errorf("%w: unknown workflow %q", domain.ErrInvalid, workflowName)
	}
	vars := map[string]any{}
	maps.Copy(vars, w.PackVars)
	maps.Copy(vars, start.Inputs)
	for k, v := range start.Supplied {
		if !slices.Contains(w.Vars, k) {
			return RunPlan{}, fmt.Errorf("%w: workflow %s has no var %q (vars: %v)", domain.ErrInvalid, workflowName, k, w.Vars)
		}
		// An empty issue or PR var renders "Implement #" with no issue to
		// work, and its key (issue-) joins every later empty start to one
		// broken run (#496). Other vars may be empty (a finding's detail).
		if (k == w.Issue || k == w.PR) && strings.TrimSpace(v) == "" {
			return RunPlan{}, fmt.Errorf("%w: workflow %s var %s is empty", domain.ErrInvalid, workflowName, k)
		}
		vars[k] = v
	}
	vars[config.RequestedByVar] = start.RequestedBy
	for _, k := range w.Vars {
		if _, ok := vars[k]; !ok {
			return RunPlan{}, fmt.Errorf("%w: workflow %s needs var %s (--var %s=...)", domain.ErrInvalid, workflowName, k, k)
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
				return RunPlan{}, fmt.Errorf("%w: workflow %s step %s: %w", domain.ErrInvalid, workflowName, s.ID, err)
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
			err = cfg.CheckInstancePool(workflowName, name)
		}
		if err != nil {
			return RunPlan{}, fmt.Errorf("%w: workflow %s step %s: %w", domain.ErrInvalid, workflowName, s.ID, err)
		}
		w.Steps[i].Pool = name
		if s.RetryPool != "" {
			rp, err := cfg.ResolvePool(&w, s.RetryPool, vars)
			if err != nil {
				return RunPlan{}, fmt.Errorf("%w: workflow %s step %s retry_pool: %w", domain.ErrInvalid, workflowName, s.ID, err)
			}
			if rp == name {
				rp = ""
			}
			w.Steps[i].RetryPool = rp
		}
		// Resource keys too (#400): an unknown resource fails the start.
		rs, err := cfg.ResolveResources(&w, s.NeedsResources, vars)
		if err != nil {
			return RunPlan{}, fmt.Errorf("%w: workflow %s step %s: %w", domain.ErrInvalid, workflowName, s.ID, err)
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
	if start.RequestedProject != "" && start.RequestedProject != proj {
		return RunPlan{}, fmt.Errorf("%w: workflow %s runs in project %s", domain.ErrInvalid, workflowName, proj)
	}
	if err := authorize(proj); err != nil {
		return RunPlan{}, err
	}
	meta, err := RunMeta(w, vars)
	if err != nil {
		return RunPlan{}, err
	}
	if start.RequestedBy != "" {
		if meta, err = MergeRunMeta(meta, map[string]any{domain.MetaRequester: map[string]string{"user": start.RequestedBy}}); err != nil {
			return RunPlan{}, err
		}
	}
	plan := RunPlan{Start: start, Workflow: w, Project: proj, Vars: vars, Meta: meta, placements: placements}
	if w.OnStart != "" {
		plan.hookDigest = cfg.HookRunPins[workflowName]
		plan.hookScope = cfg.HookScope("workflows." + workflowName)
	}
	return plan, nil
}

// stepProject is the step's pool's project, or the default project for
// a command or http step with no pool.
func stepProject(cfg *config.Config, s config.Step) string {
	if p, ok := cfg.Pools[s.Pool]; ok {
		return p.Project
	}
	return cfg.DefaultProject
}

// RunMeta is meta.github = {repo, issue|pr} when the workflow names an
// issue or pr var (#183). A numeric value is stored as a number.
func RunMeta(w config.Workflow, vars map[string]any) (json.RawMessage, error) {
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
	if w.Tracker == config.TrackerAzDO {
		if strings.TrimSpace(w.AzDOProject) == "" {
			return nil, fmt.Errorf("%w: workflow has tracker azdo but no azdo_project", domain.ErrInvalid)
		}
		raw := strings.TrimSpace(fmt.Sprint(vars[name]))
		if ref, ok := domain.ParseIssueRef(config.TrackerAzDO, w.AzDOProject, raw); ok {
			raw = ref.Key
		}
		id, err := azdo.ParseID(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: %s %q is not an Azure DevOps work item id", domain.ErrInvalid, name, vars[name])
		}
		meta := map[string]any{
			domain.MetaIssue: domain.IssueRef{
				Provider: config.TrackerAzDO,
				Scope:    strings.TrimSpace(w.AzDOProject),
				Key:      strconv.Itoa(id),
			},
		}
		if w.Repo != "" {
			meta["github"] = map[string]any{"repo": w.Repo}
		}
		return json.Marshal(meta)
	}
	var ref any = strings.TrimPrefix(fmt.Sprint(vars[name]), "#")
	if n, err := strconv.Atoi(ref.(string)); err == nil {
		ref = n
	}
	return json.Marshal(map[string]map[string]any{"github": {"repo": w.Repo, key: ref}})
}
