package hooks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	packcue "github.com/gfx-labs/jobshop/pkg/pack/cue"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

type triggerMeta struct {
	Name    string  `json:"name"`
	Key     string  `json:"key"`
	Finding *string `json:"finding,omitempty"`
}

type actionMeta struct {
	Action     int    `json:"action"`
	Invocation string `json:"invocation"`
	Key        string `json:"key,omitempty"`
}

// ResolveStart resolves the child workflow and converts its scalar inputs
// to the variables used by the host's normal run preparation path.
func ResolveStart(cfg *config.Config, in Invocation, automation *domain.RunAutomation, action automation.Action) (string, map[string]string, error) {
	workflow, err := resolveReference(cfg, in, automation, "workflow", action.Workflow)
	if err != nil {
		return "", nil, err
	}
	vars := map[string]string{}
	for _, name := range cfg.Workflows[workflow].Vars {
		if value, ok := action.Inputs[name]; ok {
			switch value := value.(type) {
			case string:
				vars[name] = value
			case json.Number, float64, bool, int, int64:
				vars[name] = fmt.Sprint(value)
			default:
				return "", nil, fmt.Errorf("workflow var %s requires a scalar input", name)
			}
		}
	}
	return workflow, vars, nil
}

// PreparedRun defers graph construction until after the dedup check. The host
// has already completed any external intake and title lookups outside its lock.
type PreparedRun struct {
	Workflow, Key string
	Build         func(extra map[string]any) (store.Graph, error)
}

// Planner reads tickets and allocates IDs. It never applies a graph.
type Planner struct {
	Store     store.Store
	OpenCount func(context.Context, string) (int, error)
	Runs      map[int]PreparedRun
}

// Plan validates a callback's whole action batch before the first graph write.
func (p Planner) Plan(ctx context.Context, runtime *Runtime, key string, in Invocation) (store.Graph, error) {
	cfg, program := runtime.Config, runtime.Programs[in.Entry]
	g := store.Graph{Revisions: in.ReadSet, Children: map[string]int64{}, Fields: map[string]json.RawMessage{}, Close: map[string]string{}}
	var run domain.Ticket
	var fields domain.RunFields
	steps := map[string]domain.Ticket{}
	ids := map[string]string{}
	previous, previousIndex := "", -1
	if in.Run != "" {
		var err error
		run, fields, err = workflow.TicketSource(p.Store.Get).LoadRun(ctx, in.Run)
		if err != nil {
			return g, err
		}
		if run.Status == domain.StatusClosed || fields.State != domain.RunRunning || fields.Automation == nil {
			return g, fmt.Errorf("%w: run no longer running", domain.ErrConflict)
		}
		if err := CheckRunScope(fields.Automation); err != nil {
			return g, err
		}
		children, err := store.Children(ctx, p.Store, in.Run)
		if err != nil {
			return g, err
		}
		g.Children[in.Run] = int64(len(children))
		if !ReadSetCurrent(ctx, p.Store, in.ReadSet) || len(children)+1 != len(in.ReadSet) {
			return g, fmt.Errorf("%w: hook input changed", domain.ErrConflict)
		}
		for _, step := range children {
			if step.Kind != domain.KindStep {
				continue
			}
			f, err := domain.DecodeFields[domain.StepFields](step)
			if err != nil {
				return g, err
			}
			steps[f.Step], ids[f.Step] = step, step.ID
			if f.Index > previousIndex {
				previous, previousIndex = f.Step, f.Index
			}
		}
	}
	finished := false
	newSteps := 0
	started := map[string]bool{}
	created := map[string]bool{}
	for i, action := range in.Actions {
		switch action.Kind {
		case "start_run":
			rp, ok := p.Runs[i]
			if !ok {
				return g, fmt.Errorf("start_run action %d was not prepared", i)
			}
			dedup := rp.Workflow + "/" + rp.Key
			if started[dedup] {
				continue
			}
			started[dedup] = true
			_, err := store.OpenRun(ctx, p.Store, rp.Workflow, rp.Key)
			if err == nil {
				continue
			}
			if !errors.Is(err, domain.ErrNotFound) {
				return g, err
			}
			extra := map[string]any{"automation": actionMeta{Invocation: key, Action: i}}
			if in.Trigger != "" {
				// trigger/<run key>, as a static run: action keys dedup
				// across invocations and finding history reads them.
				m := triggerMeta{Name: in.Trigger, Key: in.Trigger + "/" + rp.Key}
				if in.Event != nil && in.Event.Source == ScanSource {
					// The #704 hold and max_runs read the finding id on its runs.
					m.Finding = &in.Event.Delivery
				}
				extra["trigger"] = m
			}
			graph, err := rp.Build(extra)
			if err != nil {
				return g, err
			}
			if action.Title != "" {
				graph.Tickets[0].Title = action.Title
			}
			g.Tickets = append(g.Tickets, graph.Tickets...)
			g.Edges = append(g.Edges, graph.Edges...)
		case "start_step":
			if in.Run == "" {
				return g, errors.New("start_step requires a workflow invocation")
			}
			if finished {
				return g, errors.New("cannot start a step after finish_run")
			}
			if !config.OutcomePattern.MatchString(action.ID) {
				return g, fmt.Errorf("invalid step id %q", action.ID)
			}
			if ids[action.ID] != "" {
				return g, fmt.Errorf("step %q already exists", action.ID)
			}
			var placement *domain.StepPlacement
			var err error
			resources := action.NeedsResources
			poolName := action.Pool
			if action.Placement != nil {
				placement, err = domain.ResolvePlacement(*action.Placement, domain.PlacementResolver{
					ResolvePool: func(raw string) (string, error) {
						p, err := resolveReference(cfg, in, fields.Automation, "pool", raw)
						if err != nil {
							return "", err
						}
						if cfg.Pools[p].Project != run.Project {
							return "", fmt.Errorf("pool %s is outside run project %s", p, run.Project)
						}
						return p, nil
					},
					ResolveResources: cfg.CheckResources,
				})
				if err != nil {
					return g, fmt.Errorf("step %s: %w", action.ID, err)
				}
				// The step starts on its top option, like a workflow step.
				resources = placement.Options[0].Resources
				poolName = placement.Options[0].Pool
			}
			pool, err := resolveReference(cfg, in, fields.Automation, "pool", poolName)
			if err != nil {
				return g, err
			}
			if cfg.Pools[pool].Project != run.Project {
				return g, fmt.Errorf("pool %s is outside run project %s", pool, run.Project)
			}
			resources, err = cfg.CheckResources(resources)
			if err != nil {
				return g, fmt.Errorf("step %s: %w", action.ID, err)
			}
			retryPool := ""
			if action.RetryPool != "" {
				retryPool, err = resolveReference(cfg, in, fields.Automation, "pool", action.RetryPool)
				if err != nil {
					return g, err
				}
				if cfg.Pools[retryPool].Project != run.Project {
					return g, errors.New("retry_pool is outside the run project")
				}
			}
			prompt := ""
			if action.Script == "" && action.Type != config.StepCommand {
				prompt, err = program.Prompt(action)
				if err != nil {
					return g, err
				}
			}
			if action.PromptFile != "" {
				// The live pack vars go under the run's inputs: a run
				// started before a pack added a var still renders a prompt
				// that uses it (#1246). What the run accepted still wins.
				workflow := cfg.Workflows[fields.Workflow]
				vars := map[string]any{}
				maps.Copy(vars, workflow.PackVars)
				maps.Copy(vars, fields.Inputs)
				maps.Copy(vars, action.Inputs)
				vars[config.RequestedByVar] = domain.RequesterOf(run.Meta)
				prompt, err = workflow.Render(prompt, vars)
				if err != nil {
					return g, err
				}
			}
			retries := config.DefaultStepRetries
			if action.RetriesSet {
				retries = action.Retries
			}
			if err := packcue.CheckSchema(action.OutputSchema, nil, false); err != nil {
				return g, err
			}
			id, err := p.Store.NewID(run.Project)
			if err != nil {
				return g, err
			}
			title := action.Title
			if title == "" {
				title = action.ID
			}
			f := domain.StepFields{Run: run.ID, Step: action.ID, Index: len(steps) + newSteps, Retries: retries, RetryPool: retryPool, Needs: action.Needs, Inputs: action.Inputs, OutputSchema: action.OutputSchema}
			f.Resources, f.Placement, f.RetryAfter, f.MaxReviewRounds = resources, placement, action.RetryAfter, action.MaxReviewRounds
			if (action.Type == config.StepCommand || action.Script != "") && action.Worktree && cfg.Pools[pool].Repo == "" {
				return g, fmt.Errorf("step %s: worktree needs a pool with a repo, %s has none", action.ID, pool)
			}
			ticketPool := pool
			if action.Type == config.StepCommand {
				argv, err := domain.ParseCommandArgv(action.Run)
				if err != nil {
					return g, fmt.Errorf("step %s: %w", action.ID, err)
				}
				// No ticket pool, as for a script step. The spec has its own
				// retry_after, so the script field stays empty.
				f.Type, f.RetryAfter, ticketPool = config.StepCommand, "", ""
				f.CommandSpec = &domain.CommandSpec{
					Argv: slices.Clone(argv), Pool: pool, Timeout: action.Timeout,
					RetryAfter: action.RetryAfter, OnRestart: action.OnRestart, Worktree: action.Worktree,
				}
			}
			if action.Script != "" {
				// No ticket pool: the controller runs it, no session claims it.
				f.Type, f.Script, f.ScriptHook, f.ScriptPool = domain.StepScript, action.Script, in.Entry, pool
				f.Worktree, f.Timeout, ticketPool = action.Worktree, action.Timeout, ""
			}
			switch {
			case action.OnRequestChanges != "":
				f.OnRequestChanges = action.OnRequestChanges
			case slices.Contains(action.Needs, previous):
				f.OnRequestChanges = previous
			}
			if err := f.Validate(); err != nil {
				return g, fmt.Errorf("step %s: %w", action.ID, err)
			}
			meta, err := workflow.MergeRunMeta(run.Meta, map[string]any{"automation": actionMeta{Invocation: key, Action: i}})
			if err != nil {
				return g, err
			}
			nt := store.NewTicket{ID: id, Project: run.Project, Title: title, Body: prompt, Pool: ticketPool, Meta: meta}
			data, edges, err := workflow.PlanStep(nt.ID, f, ids, fields.Automation.After)
			if err != nil {
				return g, err
			}
			nt.Kind, nt.ParentID, nt.Fields = domain.KindStep, f.Run, data
			g.Tickets = append(g.Tickets, nt)
			g.Edges = append(g.Edges, edges...)
			previous = action.ID
			newSteps++
		case "finish_run":
			if in.Run == "" {
				return g, errors.New("finish_run requires a workflow invocation")
			}
			if finished || newSteps > 0 {
				return g, errors.New("finish_run cannot be combined with start_step or another finish_run")
			}
			for _, step := range steps {
				if !domain.StepFinished(step) {
					return g, fmt.Errorf("cannot finish run with unfinished step %s", step.ID)
				}
			}
			if !config.OutcomePattern.MatchString(action.Outcome) {
				return g, errors.New("invalid finish_run outcome")
			}
			fields.State = domain.RunDone
			fields.Automation.Output = action.Output
			g.Close[run.ID] = action.Outcome
			finished = true
		case "create_ticket":
			nt, skip, err := p.planTicket(ctx, cfg, key, i, in, fields.Automation, action, created)
			if err != nil {
				return g, err
			}
			if !skip {
				created[action.Key] = true
				g.Tickets = append(g.Tickets, nt)
			}
		case "comment":
			if _, err := p.Store.Get(ctx, action.Ticket); err != nil {
				return g, fmt.Errorf("comment on %s: %w", action.Ticket, err)
			}
			g.Comments = append(g.Comments, store.GraphComment{TicketID: action.Ticket, Body: action.Body})
		default:
			return g, fmt.Errorf("unsupported action %q", action.Kind)
		}
	}
	if in.Run != "" {
		a := fields.Automation
		a.Version++
		a.Applied = append(a.Applied, key)
		if a.Completed == nil {
			a.Completed = map[string]int64{}
		}
		if in.Step != "" {
			a.Completed[in.Step] = in.StepRevision
		}
		data, err := json.Marshal(fields)
		if err != nil {
			return g, err
		}
		g.Fields[run.ID] = data
	}
	if tr := cfg.Triggers[in.Trigger]; in.Trigger != "" && (tr.MaxOpen > 0 || len(tr.When.Scan) > 0) {
		limit := tr.MaxOpen
		if len(tr.When.Scan) > 0 {
			limit = tr.ScanMaxOpen()
		}
		n := 0
		for _, nt := range g.Tickets {
			if nt.Kind == domain.KindRun || nt.Kind == domain.KindTask {
				n++
			}
		}
		open, err := p.OpenCount(ctx, in.Trigger)
		if err != nil {
			return g, err
		}
		n += open
		if n > limit {
			return g, errors.New("returned batch exceeds trigger max_open")
		}
	}
	return g, nil
}

// planTicket builds a create_ticket action's task. Its key dedups per
// trigger or workflow: an open ticket with the same key, or one earlier in
// the batch, makes the action a no-op (skip). The project is the pool's,
// else the parent's, else the run's. A trigger's ticket carries
// meta.trigger, so it holds the trigger like its runs (max_open).
func (p Planner) planTicket(ctx context.Context, cfg *config.Config, key string, i int, in Invocation, a *domain.RunAutomation, action automation.Action, created map[string]bool) (store.NewTicket, bool, error) {
	owner := "workflows."
	if in.Trigger != "" {
		owner = "triggers." + in.Trigger
	} else if in.RunInput != nil {
		owner += in.RunInput.Workflow
	}
	dedup := owner + "/" + action.Key
	if created[action.Key] {
		return store.NewTicket{}, true, nil
	}
	open, err := p.Store.List(ctx, store.Filter{
		Meta:     []store.MetaMatch{{Pack: "automation", Key: "key", Value: dedup}},
		Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress}, Limit: 1,
	})
	if err != nil {
		return store.NewTicket{}, false, err
	}
	if len(open) > 0 {
		return store.NewTicket{}, true, nil
	}
	nt := store.NewTicket{Kind: domain.KindTask, Title: action.Title, Body: action.Body, Priority: action.Priority, Labels: action.Labels, ParentID: action.Parent}
	if action.Pool != "" {
		pool, err := resolveReference(cfg, in, a, "pool", action.Pool)
		if err != nil {
			return store.NewTicket{}, false, err
		}
		nt.Pool, nt.Project = pool, cfg.Pools[pool].Project
	}
	if action.Parent != "" {
		parent, err := p.Store.Get(ctx, action.Parent)
		if err != nil {
			return store.NewTicket{}, false, fmt.Errorf("create_ticket parent %s: %w", action.Parent, err)
		}
		if nt.Project == "" {
			nt.Project = parent.Project
		}
	}
	if nt.Project == "" && in.RunInput != nil {
		nt.Project = in.RunInput.Project
	}
	if nt.Project == "" {
		return store.NewTicket{}, false, errors.New("create_ticket needs a pool or parent to pick its project")
	}
	m := map[string]any{"automation": actionMeta{Invocation: key, Action: i, Key: dedup}}
	if in.Trigger != "" {
		m["trigger"] = triggerMeta{Name: in.Trigger, Key: in.Trigger + "/" + action.Key}
	}
	if nt.Meta, err = json.Marshal(m); err != nil {
		return store.NewTicket{}, false, err
	}
	if nt.ID, err = p.Store.NewID(nt.Project); err != nil {
		return store.NewTicket{}, false, err
	}
	return nt, false, nil
}
