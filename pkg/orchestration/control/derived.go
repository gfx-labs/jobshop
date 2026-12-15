package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
)

const (
	resolutionSuperseded = runservice.ResolutionSuperseded
	resolutionWithdrawn  = runservice.ResolutionWithdrawn
)

func (c *Controller) settleEscalations(ctx context.Context, runID string) {
	c.runService().SettleEscalations(ctx, runID)
}

func (c *Controller) closeDerived(ctx context.Context, t domain.Ticket, resolution, why string, final bool) {
	c.runService().CloseDerived(ctx, t, resolution, why, final)
}

func (c *Controller) commentOnce(ctx context.Context, id, text string) {
	c.runService().CommentOnce(ctx, id, text)
}

func (c *Controller) sweepDerived(ctx context.Context, cfg *config.Config) {
	c.runService().SweepDerived(ctx, cfg)
}
