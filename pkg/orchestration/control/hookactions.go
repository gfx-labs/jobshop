package control

import (
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Resolve intake and titles before taking runMu. The controller chooses
// the scope and prepares child runs exactly as for an explicit run start.
func (c *Controller) prepareHookRuns(ctx context.Context, lc *liveConfig, in hooks.Invocation) (map[int]hooks.PreparedRun, error) {
	plans := map[int]hooks.PreparedRun{}
	var automation *domain.RunAutomation
	if in.Trigger == "" {
		_, fields, err := c.loadRun(ctx, in.Run)
		if err != nil {
			return nil, err
		}
		automation = fields.Automation
	}
	for i, action := range in.Actions {
		if action.Kind != "start_run" {
			continue
		}
		workflow, vars, err := hooks.ResolveStart(lc.cfg, in, automation, action)
		if err != nil {
			return nil, err
		}
		p := rpc.RunStartParams{Workflow: workflow, Key: action.Key, Title: action.Title, Inputs: action.Inputs, Vars: vars}
		sc := scope{admin: in.Run == "", actor: "automation"}
		if in.RunInput != nil {
			sc.project = in.RunInput.Project
		}
		rp, err := c.prepareRun(ctx, lc.cfg, sc, p)
		if err != nil {
			return nil, err
		}
		plans[i] = hooks.PreparedRun{Workflow: rp.params.Workflow, Key: rp.params.Key, Build: func(extra map[string]any) (store.Graph, error) {
			return c.buildRun(lc.cfg, rp.plan, rp.params, extra, "")
		}}
	}
	return plans, nil
}

// The caller holds runMu from this configuration check through graph commit.
func (c *Controller) planHookActions(ctx context.Context, lc *liveConfig, key string, in hooks.Invocation, plans map[int]hooks.PreparedRun) (store.Graph, error) {
	if c.live.Load() != lc {
		return store.Graph{}, fmt.Errorf("%w: hook configuration changed", domain.ErrConflict)
	}
	planner := hooks.Planner{Store: c.store, Runs: plans, OpenCount: func(ctx context.Context, name string) (int, error) {
		return c.triggerEngine().OpenCount(ctx, name)
	}}
	return planner.Plan(ctx, lc.runtime, key, in)
}
