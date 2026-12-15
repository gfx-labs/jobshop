package control

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runtime"
)

func (c *Controller) tracing() runtime.Tracing {
	return runtime.Tracing{Tracer: c.tracer, Metrics: c.metrics, Ticks: &c.ticks, Log: c.log, Probe: c.probe}
}

func (c *Controller) rootSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return c.tracing().RootSpan(ctx, name, attrs...)
}

func (c *Controller) passStep(ctx context.Context, cfg *config.Config, name string, fn runtime.Step) {
	c.tracing().PassStep(ctx, cfg, name, fn)
}
