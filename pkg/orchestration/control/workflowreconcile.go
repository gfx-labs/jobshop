package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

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

// Drain the parent chain before returning to the caller. Each level has at most
// one parent. Sweeps reconcile each level separately and kick hooks once per pass.
func (c *Controller) reconcileParents(ctx context.Context, cfg *config.Config, runID string) {
	run := c.reconcileRun(ctx, cfg, runID)
	c.reconcileParentBatch(ctx, run)
	c.kickHooks()
}

// Run commands already decided the run state. Only its batch needs a refresh.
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
