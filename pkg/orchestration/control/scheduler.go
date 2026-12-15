package control

import (
	"cmp"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
)

// scheduler serializes pool overrides, recommendations and quarantine.
type scheduler struct {
	mu      sync.Mutex
	drained map[string]bool // drained pools (drainAll for every pool); persisted in scale.json
	// Pool scaling (#281): manual targets (persisted with drains), the
	// stabilization samples and each pool's last desired count.
	scaleTargets map[string]int
	scaleHist    map[string][]scaleplan.Sample
	scaleViews   map[string]int
	// Pool crash-loop quarantine, memory only (see quarantine.go).
	poolCrashLog    map[string][]time.Time
	poolPausedUntil map[string]time.Time
	// poolPauseReason is the last session error and failed preflight
	// checks behind a crash-loop pause (JOB-27).
	poolPauseReason map[string]string
	// readyWakes are the per-pool wake channels idle runners wait on
	// (readywake.go, JOB-197); a wake closes and removes a pool's.
	readyMu         sync.Mutex
	readyWakes      map[string]chan struct{}
	poolQuarantined map[string]string
}

func newScheduler() scheduler {
	return scheduler{
		drained: map[string]bool{}, scaleTargets: map[string]int{},
		scaleHist: map[string][]scaleplan.Sample{}, scaleViews: map[string]int{},
		poolCrashLog: map[string][]time.Time{}, poolPausedUntil: map[string]time.Time{},
		poolPauseReason: map[string]string{}, poolQuarantined: map[string]string{},
	}
}

// poolDrained reports whether sessions of pool should take no new work.
func (c *scheduler) poolDrained(pool string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.drained[drainAll] || (pool != "" && c.drained[pool])
}

// setQuarantine records pool's permanent quarantine and reports whether
// it was quarantined already.
func (c *scheduler) setQuarantine(pool, reason string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, already := c.poolQuarantined[pool]
	c.poolQuarantined[pool] = reason
	return already
}

// Reload clears quarantines except those just set by preflight.
func (c *scheduler) unquarantineExcept(pool string, keep map[string]string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for p := range c.poolQuarantined {
		if _, kept := keep[p]; !kept && (pool == "" || p == pool) {
			delete(c.poolQuarantined, p)
			delete(c.poolPausedUntil, p)
			delete(c.poolPauseReason, p)
			out = append(out, p)
		}
	}
	if pool != "" {
		delete(c.poolPausedUntil, pool)
		delete(c.poolPauseReason, pool)
		c.poolCrashLog[pool] = nil
	}
	return out
}

// poolPauseWhy is the reason pool was paused for crash-looping.
func (c *scheduler) poolPauseWhy(pool string) string {
	return cmp.Or(c.poolPauseReason[pool], "sessions crash-looping")
}

// readyChan is the channel the next wake of pool closes.
func (c *scheduler) readyChan(pool string) <-chan struct{} {
	c.readyMu.Lock()
	defer c.readyMu.Unlock()
	ch, ok := c.readyWakes[pool]
	if !ok {
		if c.readyWakes == nil {
			c.readyWakes = map[string]chan struct{}{}
		}
		ch = make(chan struct{})
		c.readyWakes[pool] = ch
	}
	return ch
}

// wakePool ends the idle wait of every runner of pool.
func (c *scheduler) wakePool(pool string) {
	c.readyMu.Lock()
	defer c.readyMu.Unlock()
	if ch := c.readyWakes[pool]; ch != nil {
		close(ch)
		delete(c.readyWakes, pool)
	}
}

// wakeAllPools wakes every pool. A close can unblock a ticket of another
// pool, and a reload can change resource caps, so those wake them all.
func (c *scheduler) wakeAllPools() {
	c.readyMu.Lock()
	defer c.readyMu.Unlock()
	for pool, ch := range c.readyWakes {
		close(ch)
		delete(c.readyWakes, pool)
	}
}

func (c *scheduler) poolScale(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.scaleViews[name]
}

// desired updates the recommendation and history under the same lock.
func (c *scheduler) desired(name string, p config.Pool, demand, open int, now time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, hist := c.scaleOverrideLocked(name, p).Recommend(p, demand, open, now, c.scaleHist[name])
	c.scaleHist[name] = hist
	c.scaleViews[name] = d
	return d
}

// A drain or manual target overrides both automatic scaling and the idle floor.
func (c *scheduler) scaleOverrideLocked(pool string, p config.Pool) scaleplan.Target {
	t, ok := c.scaleTargets[pool]
	return scaleplan.Override(p, c.drained[drainAll] || c.drained[pool], t, ok)
}
