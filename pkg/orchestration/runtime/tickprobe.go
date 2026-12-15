package runtime

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
)

// beginTick snapshots before a tick; the result goes to EndTick.
func (c Tracing) beginTick() tickprobe.Snapshot {
	if c.Probe == nil {
		return tickprobe.Snapshot{}
	}
	return c.Probe.Snap()
}

// EndTick logs the slow tick report when the tick took the probe's
// threshold or more. It runs before finishTick, still under tickMu.
func (c Tracing) EndTick(ctx context.Context, span trace.Span, a tickprobe.Snapshot, took time.Duration) {
	if c.Probe == nil || took < c.Probe.Threshold {
		return
	}
	steps, trig := c.Ticks.Current()
	r := c.Probe.Report(a, c.Probe.Snap(), steps)
	if r.SlowestStep == "run_triggers" && trig.Name != "" {
		r.SlowestTrigger, r.TriggerSeconds = trig.Name, trig.Took.Seconds()
	}
	attrs := r.Attrs()
	span.SetAttributes(append(attrs, attribute.Bool("jobshop.tick.slow", true))...)
	args := []any{"seconds", fmt.Sprintf("%.3f", took.Seconds())}
	for _, kv := range attrs {
		args = append(args, strings.TrimPrefix(string(kv.Key), "jobshop.tick."), kv.Value.String())
	}
	c.Log.WarnContext(ctx, "slow tick", args...)
}
