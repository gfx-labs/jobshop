package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

func (c *Controller) stepEvent(ctx context.Context, cfg *config.Config, step domain.Ticket) {
	c.runService().StepEvent(ctx, cfg, step)
}

func (c *Controller) stepEvents(ctx context.Context, cfg *config.Config, ids []string) {
	c.runService().StepEvents(ctx, cfg, ids)
}

func (c *Controller) reconcileParents(ctx context.Context, cfg *config.Config, runID string) {
	c.runService().ReconcileParents(ctx, cfg, runID)
}

func (c *Controller) runChanged(ctx context.Context, runID string) {
	c.runService().RunChanged(ctx, runID)
}
