package control

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// beginTick snapshots before a tick; the result goes to endTick.
func (c *Controller) beginTick() tickprobe.Snapshot {
	if c.probe == nil {
		return tickprobe.Snapshot{}
	}
	return c.probe.Snap()
}

// endTick logs the slow tick report when the tick took the probe's
// threshold or more. It runs before finishTick, still under tickMu.
func (c *Controller) endTick(ctx context.Context, span trace.Span, a tickprobe.Snapshot, took time.Duration) {
	if c.probe == nil || took < c.probe.Threshold {
		return
	}
	c.statusMu.Lock()
	steps := maps.Clone(c.tickSteps)
	trig := c.tickTrigger
	c.statusMu.Unlock()
	r := c.probe.Report(a, c.probe.Snap(), steps)
	if r.SlowestStep == "run_triggers" && trig.Name != "" {
		r.SlowestTrigger, r.TriggerSeconds = trig.Name, trig.Took.Seconds()
	}
	attrs := r.Attrs()
	span.SetAttributes(append(attrs, attribute.Bool("jobshop.tick.slow", true))...)
	args := []any{"seconds", fmt.Sprintf("%.3f", took.Seconds())}
	for _, kv := range attrs {
		args = append(args, strings.TrimPrefix(string(kv.Key), "jobshop.tick."), kv.Value.String())
	}
	c.log.WarnContext(ctx, "slow tick", args...)
}
