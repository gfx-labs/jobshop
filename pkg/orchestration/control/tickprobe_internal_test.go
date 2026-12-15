package control

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

const quietYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
`

// TestSlowTickLogged (JOB-212): a pass at or over the threshold logs one
// "slow tick" record with the hints, and a faster one logs nothing.
func TestSlowTickLogged(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, dir := offTickController(t, quietYAML, &log)
	c.tracer = noop.NewTracerProvider().Tracer("test")
	c.probe = tickprobe.New(time.Hour, filepath.Join(dir, "db"), nil)
	c.ticks.Begin()
	c.tick()
	assert.NotContains(t, log.String(), "slow tick")

	c.probe = tickprobe.New(time.Nanosecond, filepath.Join(dir, "db"), nil)
	c.tick()
	out := log.String()
	assert.Contains(t, out, "slow tick")
	assert.Contains(t, out, "hints=")
	assert.Contains(t, out, "slowest_step=")
}

// clockStore moves the fake clock when the store lists the newest ticket of
// the named trigger: a trigger that takes seconds, with no sleep.
type clockStore struct {
	store.Store
	clk     *scanClock
	trigger string
	cost    time.Duration
}

func (s clockStore) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if f.MetaValue == s.trigger && f.Order == store.OrderNewest {
		s.clk.advance(s.cost)
	}
	return s.Store.List(ctx, f)
}

const slowTriggerYAML = quietYAML + `triggers:
  quick:
    when: {cron: '0 6 1 1 *'}
    ticket: {title: quick, pool: dev}
  molasses:
    when: {cron: '0 6 1 1 *'}
    ticket: {title: molasses, pool: dev}
`

// TestSlowTickNamesTrigger (#1288): a slow tick whose slowest step is
// run_triggers names the trigger that took longest, and says nothing of
// triggers when another step was the slowest.
func TestSlowTickNamesTrigger(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, clk, dir := offTickController(t, slowTriggerYAML, &log)
	c.store = clockStore{Store: c.store, clk: clk, trigger: "molasses", cost: 3 * time.Second}
	c.probe = tickprobe.New(time.Second, filepath.Join(dir, "db"), nil)
	span := noop.NewTracerProvider().Tracer("test")
	_, sp := span.Start(t.Context(), "tick")

	c.ticks.Begin()
	c.ticks.Step("run_triggers", 3200*time.Millisecond)
	c.ticks.Step("sweep", 100*time.Millisecond)
	c.testTriggerPass(t)
	c.tracing().EndTick(t.Context(), sp, tickprobe.Snapshot{}, 4*time.Second)
	out := log.String()
	assert.Contains(t, out, "slowest_trigger=molasses")
	assert.Contains(t, out, "slowest_trigger_seconds=3")
	assert.NotContains(t, out, "slowest_trigger=quick")

	seen := len(out)
	c.ticks.Begin()
	c.ticks.Step("run_triggers", 100*time.Millisecond)
	c.ticks.Step("sweep", 3*time.Second)
	c.tracing().EndTick(t.Context(), sp, tickprobe.Snapshot{}, 4*time.Second)
	next := log.String()[seen:]
	assert.Contains(t, next, "slow tick")
	assert.NotContains(t, next, "slowest_trigger")
}

// TestFirstTicksLogged (#1325): the first two ticks after a start log their
// per-step seconds even when they are quick, and the third does not.
func TestFirstTicksLogged(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, dir := offTickController(t, quietYAML, &log)
	c.tracer = noop.NewTracerProvider().Tracer("test")
	c.probe = tickprobe.New(time.Hour, filepath.Join(dir, "db"), nil)
	c.ticks.Begin()
	for range 3 {
		c.tick()
	}
	out := log.String()
	assert.NotContains(t, out, "slow tick")
	assert.Equal(t, 2, strings.Count(out, "first ticks"), out)
	assert.Contains(t, out, "tick=1 ")
	assert.Contains(t, out, "tick=2 ")
	assert.NotContains(t, out, "tick=3 ")
	assert.Contains(t, out, "step_supervise=")
	assert.Contains(t, out, "step_run_triggers=")
}

// TestScanSessionsOffTick (JOB-221): scan_sessions runs as a housekeeping
// step, not under tickMu, so a slow scan cannot hold up the supervisor pass.
func TestScanSessionsOffTick(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, _ := offTickController(t, quietYAML, &log)
	c.tracer = noop.NewTracerProvider().Tracer("test")
	c.ticks.Begin()
	var scans int
	c.scanHook = func(name string) {
		if name == "list_open" {
			scans++
		}
	}

	c.tick()
	assert.Zero(t, scans, "a tick does not scan")
	steps, _ := c.ticks.Current()
	_, ok := steps["scan_sessions"]
	assert.False(t, ok, "scan_sessions is not a tick step")

	c.housekeeping()
	assert.Equal(t, 1, scans, "housekeeping scans")
}

// TestPassWakeCoalesces (JOB-193): invocations applied while a pass runs
// leave one wake, so the serve loop runs one further pass, not one each.
func TestPassWakeCoalesces(t *testing.T) {
	t.Parallel()
	c, _, _ := offTickController(t, offTickCommandYAML, io.Discard)
	// The pass holds tickMu; the serve loop is inside it, not receiving.
	unlock := c.tickMu.Acquire(t.Context(), c.metrics, "tick", "")
	applied := hooks.Invocation{Run: "no-such-run", Plan: &store.Graph{Tickets: []store.NewTicket{{ID: "a"}}}}
	for range 5 {
		c.hooks().HookApplied(t.Context(), applied)
	}
	c.wakePass()
	unlock()
	assert.Len(t, c.offWake, 1, "five applied invocations and a direct wake leave one")

	// The loop takes it and runs one pass; nothing else is queued.
	<-c.offWake
	assert.Empty(t, c.offWake)
}

// TestPassWakeWithoutChannel (JOB-193): a controller built by hand has no
// wake channel and ignores a wake.
func TestPassWakeWithoutChannel(t *testing.T) {
	t.Parallel()
	c := &Controller{}
	c.wakePass()
}

// passListCalls makes n open sessions of pool dev, every other one holding
// a ticket, and returns how many List calls one supervise makes.
func passListCalls(t *testing.T, n int) int {
	t.Helper()
	c, _, _ := scanController(t)
	c.metrics = testMetrics(t)
	ctx := t.Context()
	counter := &storetest.CallCounter{Store: c.store}
	c.store = counter
	for i := range n {
		s := storetest.CreateSession(t, c.store, "dev")
		if i%2 == 0 {
			storetest.CreateTicket(t, c.store, store.NewTicket{Title: "t", Pool: "dev"})
			_, _, err := c.store.ClaimNext(ctx, store.ClaimNext{Project: "js", Pool: "dev", Holder: s.ID, Lease: c.leaseDur()})
			require.NoError(t, err)
		}
	}
	counter.Reset()
	c.supervise(ctx, c.config(), c.leaseDur())
	return counter.Lists + counter.Children
}

// TestSuperviseQueriesDoNotGrowWithSessions (JOB-197): the held state for
// heartbeats, gauges and the scale plan is one read per pass, so a pass
// over 20 sessions lists as often as one over 2.
func TestSuperviseQueriesDoNotGrowWithSessions(t *testing.T) {
	t.Parallel()
	few := passListCalls(t, 2)
	many := passListCalls(t, 20)
	assert.Equal(t, few, many, "List calls per supervise pass, 2 sessions vs 20")
	assert.Positive(t, few)
}
