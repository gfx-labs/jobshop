package control

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/housekeeping"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Housekeeping runs apart from the supervisor tick so a slow prune cannot
// delay lease sweeps or scaling (JOB-197). With Options.Pass, requested
// passes drive housekeeping after the tick instead of starting the loop.

// housekeepingSteps are the step names, in run order.
var housekeepingSteps = []string{
	"scan_sessions", "prune_sessions", "prune_inbox", "prune_write_keys", "prune_sync", "prune_artifacts", "expire_learnings", "compress_journals", "maintain_store",
}

func (c *Controller) pumpHousekeeping() {
	if c.opt.Pass == nil {
		housekeeping.Pump(c.ctx, c.clk(), c.housekeeping)
	}
}

func (c *Controller) housekeeping() {
	c.cleanup.Run(c.ctx, func() {
		ctx, span := c.rootSpan(c.ctx, "housekeeping")
		defer span.End()
		cfg := c.config()
		c.hkStep(ctx, cfg, "scan_sessions", func(ctx context.Context, _ *config.Config) { c.scanSessions(ctx) })
		c.hkStep(ctx, cfg, "prune_sessions", c.pruneSessions)
		c.hkStep(ctx, cfg, "prune_inbox", c.pruneInbox)
		c.hkStep(ctx, cfg, "prune_write_keys", c.pruneWriteKeys)
		c.hkStep(ctx, cfg, "prune_sync", c.pruneSync)
		c.hkStep(ctx, cfg, "prune_artifacts", c.pruneArtifacts)
		c.hkStep(ctx, cfg, "expire_learnings", c.expireLearnings)
		c.hkStep(ctx, cfg, "compress_journals", c.maybeCompressJournals)
		c.hkStep(ctx, cfg, "maintain_store", c.maintainStore)
	})
}

// hkStep runs one housekeeping step under a span and records its
// duration as jobshop.housekeeping.duration{step}. It is not a tick step:
// the tick's step histogram and status carry the pass only.
func (c *Controller) hkStep(ctx context.Context, cfg *config.Config, name string, fn func(ctx context.Context, cfg *config.Config)) {
	ctx, span := telemetry.StartSpan(ctx, "housekeeping "+name, attribute.String("jobshop.housekeeping.step", name))
	defer span.End()
	start := time.Now()
	defer c.metrics.SinceHousekeeping(ctx, name, start)
	// A slow tick lists the steps that ran during it (JOB-212).
	if c.probe != nil {
		done := c.probe.HouseStart(name, start)
		defer func() { done(time.Now()) }()
	}
	fn(ctx, cfg)
}

func (c *Controller) logPrune(ctx context.Context, failure, success, key string, n int64, err error) {
	if err != nil {
		if ctx.Err() == nil {
			c.log.ErrorContext(ctx, failure, "err", err)
		}
	} else if n > 0 {
		c.log.InfoContext(ctx, success, key, n)
	}
}
