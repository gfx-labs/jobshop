package tickprobe

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// PassLock serializes supervisor passes and traces waits for the current
// holder (JOB-109). The zero value is ready for use.
type PassLock struct {
	mu       sync.Mutex
	holderMu sync.Mutex
	holder   lockHolder

	spanMin  time.Duration // tests lower the span threshold
	waitHook func()        // tests release the holder after the waiter reads it
}

type lockHolder struct {
	who, trigger string
	span         trace.SpanContext
}

// Acquire takes the pass lock for who (tick, webhook, event or check) and
// returns its unlock function. Only trigger jobs supply a trigger name.
func (l *PassLock) Acquire(ctx context.Context, metrics *telemetry.Metrics, who, trigger string) func() {
	start := time.Now()
	// Snapshot before blocking: the holder will be gone when Lock returns.
	l.holderMu.Lock()
	prev := l.holder
	l.holderMu.Unlock()
	if l.waitHook != nil {
		l.waitHook()
	}
	l.mu.Lock()
	metrics.SinceLock(ctx, "tick", who, start)
	threshold := l.spanMin
	if threshold <= 0 {
		threshold = telemetry.LockSpanThreshold
	}
	prev.recordWait(ctx, who, start, threshold)
	l.holderMu.Lock()
	l.holder = lockHolder{who: who, trigger: trigger, span: trace.SpanContextFromContext(ctx)}
	l.holderMu.Unlock()
	return func() {
		l.holderMu.Lock()
		l.holder = lockHolder{}
		l.holderMu.Unlock()
		l.mu.Unlock()
	}
}

func (h lockHolder) recordWait(ctx context.Context, who string, start time.Time, threshold time.Duration) {
	if h.who == "" {
		telemetry.RecordSlow(ctx, "wait tickMu", start, threshold, nil,
			telemetry.AttrLock.String("tickMu"), telemetry.AttrLockWaiter.String(who))
		return
	}
	attrs := []attribute.KeyValue{
		telemetry.AttrLock.String("tickMu"),
		telemetry.AttrLockHolder.String(h.who),
		telemetry.AttrLockWaiter.String(who),
	}
	if h.trigger != "" {
		attrs = append(attrs, telemetry.AttrLockHolderTrigger.String(h.trigger))
	}
	var links []trace.Link
	if h.span.IsValid() {
		links = append(links, trace.Link{SpanContext: h.span})
	}
	telemetry.RecordSlowLinks(ctx, "wait tickMu", start, threshold, nil, links, attrs...)
}
