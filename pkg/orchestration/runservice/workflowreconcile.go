package runservice

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// StepEvent runs after a call that may have counted a step failure.
func (c *Service) StepEvent(ctx context.Context, cfg *config.Config, step domain.Ticket) {
	if step.Kind != domain.KindStep || step.ParentID == "" {
		return
	}
	c.ReconcileParents(ctx, cfg, step.ParentID)
}

// StepEvents is StepEvent for ticket ids (release-all and lease sweep).
func (c *Service) StepEvents(ctx context.Context, cfg *config.Config, ids []string) {
	for _, id := range ids {
		if t, err := c.Store.Get(ctx, id); err == nil {
			c.StepEvent(ctx, cfg, t)
		}
	}
}

// ReconcileParents drains the parent chain before returning to the caller. Each level has at most
// one parent. Sweeps reconcile each level separately and kick hooks once per pass.
func (c *Service) ReconcileParents(ctx context.Context, cfg *config.Config, runID string) {
	run := c.reconcileRun(ctx, cfg, runID)
	c.reconcileParentBatch(ctx, run)
	c.KickHooks()
}

// RunChanged refreshes the parent batch after a run command decides the run state.
func (c *Service) RunChanged(ctx context.Context, runID string) {
	if run, err := c.Store.Get(ctx, runID); err == nil {
		c.reconcileParentBatch(ctx, run)
	}
}

func (c *Service) reconcileParentBatch(ctx context.Context, run domain.Ticket) {
	if run.ParentID != "" {
		c.reconcileBatch(ctx, run.ParentID)
	}
}

// reconcileRun is ReconcileParents without the batch event and hook kick (the
// tick does those once after sweeping every run). It reads the run and its
// steps once and returns the run (zero when unreadable). escalateRun and
// CompleteRun re-read under RunMu before writing, so they run only when
// this snapshot says there is work. A stale snapshot is safe: the writers
// decide on fresh reads, and a missed change is caught by the next event
// or tick.
func (c *Service) reconcileRun(ctx context.Context, cfg *config.Config, runID string) domain.Ticket {
	// Gated steps are decided first: a skip may finish the run.
	steps := c.gateSteps(ctx, runID)
	run, err := c.Store.Get(ctx, runID)
	if err != nil {
		return domain.Ticket{}
	}
	if steps == nil {
		if steps, err = store.Children(ctx, c.Store, runID); err != nil {
			return run
		}
	}
	c.EscalateFailedSteps(ctx, cfg, steps)
	if run.Kind != domain.KindRun || run.Status == domain.StatusClosed {
		return run
	}
	f, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil {
		return run
	}
	switch workflow.RunDecision(f, steps) {
	case domain.RunNeedsHuman:
		c.EscalateRun(ctx, cfg, runID)
	case domain.RunDone:
		c.CompleteRun(ctx, runID)
	}
	return run
}
