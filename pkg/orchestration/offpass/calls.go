// Package offpass runs slow calls outside the supervisor pass. The controller
// takes the results on a later pass and owns the store writes (JOB-103).
package offpass

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Calls tracks one controller's running calls and unclaimed results.
type Calls struct {
	// Start tracks the goroutine through shutdown. If nil, calls run inline.
	Start   func(func())
	Context func() context.Context
	Now     func() time.Time
	Wake    func()
	Log     *slog.Logger
	Metrics *telemetry.Metrics

	mu      sync.Mutex
	running map[string]bool
	done    map[string]result
}

type result struct {
	val any
	at  time.Time
}

// Discard unclaimed results when their slot or ticket has gone away.
const resultKeep = 10 * time.Minute

// Take returns key's finished result and forgets it.
func (c *Calls) Take(key string) (any, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.done[key]
	delete(c.done, key)
	return d.val, ok
}

// Go reports whether it started fn. A background call holds its key until
// it finishes or, with keep, until the pass takes its result.
func (c *Calls) Go(key, poller string, timeout time.Duration, keep bool, fn func(context.Context) any) bool {
	if c.Start == nil {
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		v := fn(ctx)
		cancel()
		c.finish(key, keep, v)
		return true
	}
	c.mu.Lock()
	if _, ok := c.done[key]; ok || c.running[key] {
		c.mu.Unlock()
		return false
	}
	if c.running == nil {
		c.running = make(map[string]bool)
	}
	c.running[key] = true
	c.mu.Unlock()
	c.Start(func() {
		ctx, cancel := context.WithTimeout(c.Context(), timeout)
		v := fn(ctx)
		c.CheckTimeout(ctx, poller, key, timeout)
		cancel()
		c.finish(key, keep, v)
	})
	return true
}

func (c *Calls) finish(key string, keep bool, v any) {
	// Publish the result before another pass can start the same call.
	c.mu.Lock()
	delete(c.running, key)
	if !keep {
		c.mu.Unlock()
		return
	}
	if c.done == nil {
		c.done = make(map[string]result)
	}
	now := c.Now()
	for k, d := range c.done {
		if now.Sub(d.at) > resultKeep {
			delete(c.done, k)
		}
	}
	c.done[key] = result{val: v, at: now}
	c.mu.Unlock()
	c.Wake()
}

// CheckTimeout reports a call's deadline, not cancellation during shutdown.
func (c *Calls) CheckTimeout(ctx context.Context, poller, key string, timeout time.Duration) {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		c.TimedOut(poller, timeout, "key", strings.ReplaceAll(key, "\x00", " "))
	}
}

// TimedOut logs and counts timeouts for both keyed calls and trigger checks.
func (c *Calls) TimedOut(poller string, timeout time.Duration, args ...any) {
	ctx := c.Context()
	c.Log.WarnContext(ctx, "off-pass call exceeded its timeout", append([]any{"poller", poller, "timeout", timeout}, args...)...)
	if c.Metrics != nil {
		c.Metrics.PollerTimeouts.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPoller.String(poller)))
	}
}
