package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
)

func (c *Controller) findingTitle(ctx context.Context, cfg *config.Config, tr config.Trigger, s triggers.Finding, workflow, key string) (string, error) {
	return c.runService().FindingTitle(ctx, cfg, tr, s, workflow, key)
}
