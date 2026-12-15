package control

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// firstTicksLogged is how many ticks after a start log their per-step
// seconds (#1325). Only a slow tick was logged before, so a restart whose
// first ticks stayed under the slow threshold left no numbers to compare.
const firstTicksLogged = 2

// firstTickArgs is the log record of one of the first ticks: its number,
// seconds and one step_<name> value per step, in name order.
func firstTickArgs(n int, seconds float64, steps map[string]float64) []any {
	args := []any{"tick", n, "seconds", strconv.FormatFloat(seconds, 'f', 3, 64)}
	for _, name := range slices.Sorted(maps.Keys(steps)) {
		args = append(args, "step_"+name, strconv.FormatFloat(steps[name], 'f', 4, 64))
	}
	return args
}

// tickHistory keeps in-progress measurements separate from the last published tick.
type tickHistory struct {
	mu      sync.Mutex
	steps   map[string]float64
	slowest triggers.Slowest
	last    rpc.SystemStatus
	samples []float64
	count   int
}

func (h *tickHistory) begin() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.steps = map[string]float64{}
	h.slowest = triggers.Slowest{}
}

func (h *tickHistory) step(name string, start time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.steps == nil {
		h.steps = map[string]float64{}
	}
	h.steps[name] = time.Since(start).Seconds()
}

func (h *tickHistory) trigger(s triggers.Slowest) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s.Took > h.slowest.Took {
		h.slowest = s
	}
}

func (h *tickHistory) current() (map[string]float64, triggers.Slowest) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return maps.Clone(h.steps), h.slowest
}

func (h *tickHistory) snapshot() rpc.SystemStatus {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.snapshotLocked()
}

func (h *tickHistory) snapshotLocked() rpc.SystemStatus {
	out := h.last
	out.Steps = maps.Clone(out.Steps)
	return out
}

func (h *tickHistory) finish(now, start time.Time) (rpc.SystemStatus, []any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.last.LastTick = now
	h.last.TickSeconds = time.Since(start).Seconds()
	h.last.Steps = maps.Clone(h.steps)
	h.count++
	var first []any
	if h.count <= firstTicksLogged {
		first = firstTickArgs(h.count, h.last.TickSeconds, h.steps)
	}
	h.samples = append(h.samples, h.last.TickSeconds)
	if len(h.samples) > 60 {
		h.samples = h.samples[1:]
	}
	samples := slices.Sorted(slices.Values(h.samples))
	h.last.Samples = len(samples)
	h.last.P95Seconds = samples[(len(samples)-1)*95/100]
	return h.snapshotLocked(), first
}

func (c *Controller) finishTick(start time.Time) {
	status, first := c.ticks.finish(c.now(), start)
	if first != nil {
		c.log.Info("first ticks", first...)
	}
	if c.events != nil {
		c.events.Publish([]rpc.Event{{Kind: rpc.EventKindSystem, System: &status, Time: status.LastTick}})
	}
}

// systemStatus answers any caller, admin socket or session of any project
// (#1292). rpc.SystemStatus holds only timings, counts and the names of
// the fixed tick steps: no paths, tickets or tokens. A field that carries
// anything else must be left out for a caller without the pool-list grant.
func (c *Controller) systemStatus(_ context.Context, _ scope, _ struct{}) (any, error) {
	return c.ticks.snapshot(), nil
}
