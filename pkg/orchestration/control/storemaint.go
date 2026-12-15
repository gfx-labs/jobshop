package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// maintainStore refreshes the store's planner statistics (JOB-191).
func (c *Controller) maintainStore(ctx context.Context, _ *config.Config) {
	if !c.cleanup.StoreDue(c.now()) {
		return
	}
	if err := c.store.Maintain(ctx); err != nil && ctx.Err() == nil {
		c.log.ErrorContext(ctx, "store maintenance", "err", err)
	}
}
