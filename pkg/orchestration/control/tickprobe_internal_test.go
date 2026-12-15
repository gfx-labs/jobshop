package control

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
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
