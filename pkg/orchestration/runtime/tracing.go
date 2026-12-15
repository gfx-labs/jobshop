package runtime

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Tracing shares the controller's pass history with event and reload paths.
type Tracing struct {
	Tracer  trace.Tracer
	Metrics *telemetry.Metrics
	Ticks   *tickprobe.History
	Log     *slog.Logger
	Probe   *tickprobe.Probe
}

// RootSpan starts a root span (a new trace) for work that runs in its own
// goroutine, so what it does is not an orphan: an event job or a trigger
// check replay. The controller's tracer is nil in tests that build one by
// hand, which get a non-recording span.
func (c Tracing) RootSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	tr := c.Tracer
	if tr == nil {
		tr = noop.NewTracerProvider().Tracer(telemetry.Scope)
	}
	return tr.Start(ctx, name, trace.WithNewRoot(), trace.WithAttributes(attrs...))
}

// step runs one named part of a pass under a child span of ctx's span and
// records its duration (jobshop.tick.step.duration{step}), so a slow tick
// names its slow part. fn gets the step's ctx: the store, HTTP and exec
// spans below it nest under the step.
func (c Tracing) step(ctx context.Context, name string, fn func(ctx context.Context)) {
	ctx, span := telemetry.StartSpan(ctx, "tick "+name, attribute.String("jobshop.tick.step", name))
	// The store names the step in its writer log (#1273).
	ctx = store.WithStep(ctx, name)
	start := time.Now()
	defer func() {
		c.Metrics.SinceStep(ctx, name, start)
		c.Ticks.Step(name, time.Since(start))
		span.End()
	}()
	fn(ctx)
}

// PassStep is step for a pass function that takes the config the pass
// loaded once (JOB-104).
func (c Tracing) PassStep(ctx context.Context, cfg *config.Config, name string, fn Step) {
	c.step(ctx, name, func(ctx context.Context) { fn(ctx, cfg) })
}
