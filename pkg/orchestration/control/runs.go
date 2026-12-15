package control

import (
	"context"
	"encoding/json"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func runMeta(w config.Workflow, vars map[string]any) (json.RawMessage, error) {
	return workflow.RunMeta(w, vars)
}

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

func (c *Controller) runListData(ctx context.Context, sc scope, p rpc.RunListParams) ([]domain.Ticket, error) {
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

func (c *Controller) completeRun(ctx context.Context, runID string) {
	c.runService().CompleteRun(ctx, runID)
}

func (c *Controller) sweepRuns(ctx context.Context, cfg *config.Config) {
	runs := c.runService()
	if c.metricsServing {
		runs.RecordRunGauges = c.recordRunGauges
	}
	runs.SweepRuns(ctx, cfg)
}
