package tickprobe

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// TestLockWaitNamesHolder (JOB-109): a wait for tickMu records who held
// it (kind and trigger), who waited, and links the holder's span.
func TestLockWaitNamesHolder(t *testing.T) {
	t.Parallel()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.WithoutCancel(t.Context())) })
	tr := tp.Tracer("test")
	holderCtx, holder := tr.Start(t.Context(), "trigger event red")
	defer holder.End()
	waiterCtx, waiter := tr.Start(t.Context(), "supervisor tick")
	defer waiter.End()
	lock := PassLock{spanMin: time.Nanosecond}
	unlock := lock.Acquire(holderCtx, nil, "event", "red")
	exp.Reset()

	// Release only after the waiter has observed the event job.
	committed := make(chan struct{})
	lock.waitHook = func() { close(committed) }
	done := make(chan struct{})
	go func() {
		defer close(done)
		lock.Acquire(waiterCtx, nil, "tick", "")()
	}()
	<-committed
	unlock()
	<-done

	spans := exp.GetSpans()
	require.Len(t, spans, 1)
	wait := spans[0]
	assert.Equal(t, "wait tickMu", wait.Name)
	assert.ElementsMatch(t, []attribute.KeyValue{
		attribute.String("jobshop.lock", "tickMu"),
		attribute.String("jobshop.lock.for", "event"),
		attribute.String("jobshop.lock.holder.trigger", "red"),
		attribute.String("jobshop.lock.waiter", "tick"),
	}, wait.Attributes)
	require.Len(t, wait.Links, 1)
	assert.True(t, holder.SpanContext().Equal(wait.Links[0].SpanContext))
	assert.True(t, waiter.SpanContext().Equal(wait.Parent))

	// The next wait must not name or link the released holder.
	lock.waitHook = nil
	exp.Reset()
	lock.Acquire(waiterCtx, nil, "webhook", "")()
	spans = exp.GetSpans()
	require.Len(t, spans, 1)
	assert.Empty(t, spans[0].Links)
	assert.ElementsMatch(t, []attribute.KeyValue{
		attribute.String("jobshop.lock", "tickMu"),
		attribute.String("jobshop.lock.waiter", "webhook"),
	}, spans[0].Attributes)
}
