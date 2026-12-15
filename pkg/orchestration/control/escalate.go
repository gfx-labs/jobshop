package control

import (
	"context"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// recordRunGauges sets jobshop.runs.needs_human per project.
func (c *Controller) recordRunGauges(ctx context.Context, cfg *config.Config) {
	runs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunNeedsHuman, Order: store.OrderNewest})
	if err != nil {
		return
	}
	counts := map[string]int64{}
	for name := range cfg.Projects {
		counts[name] = 0
	}
	for _, r := range runs {
		if r.Status != domain.StatusClosed {
			counts[r.Project]++
		}
	}
	for p, n := range counts {
		c.metrics.RunsNeedsHuman.Record(ctx, n, metric.WithAttributes(telemetry.AttrProject.String(p)))
	}
}
