package scaleplan

import (
	"maps"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// Target is the pool's manual or drain override.
type Target struct {
	Count int
	Fixed bool
}

// Override gives drains precedence over a manual target and caps the target.
func Override(p config.Pool, drained bool, manual int, set bool) Target {
	if drained {
		return Target{Fixed: true}
	}
	return Target{Count: min(max(manual, 0), p.MaxSessions), Fixed: set}
}

// Recommend seeds the first window with the open count, so adopted sessions
// get the same scale_down_after grace as after a burst. Overrides do not
// contribute samples to the automatic window.
func (t Target) Recommend(p config.Pool, demand, open int, now time.Time, hist []Sample) (int, []Sample) {
	if hist == nil {
		hist = []Sample{{At: now, N: min(open, p.MaxSessions)}}
	}
	if t.Fixed {
		return t.Count, hist
	}
	return Desired(p, demand, now, hist)
}

// WarmFloor returns the minimum idle capacity for this target.
func (t Target) WarmFloor(p config.Pool) int {
	if t.Fixed {
		return t.Count
	}
	return p.MinSessions
}

// Rotation counts all cordons and only the idle sessions still in rotation.
func Rotation(sessions []Session) (cordoned, idle int) {
	for _, s := range sessions {
		if s.Cordon != "" {
			cordoned++
		} else if s.Idle {
			idle++
		}
	}
	return cordoned, idle
}

// Reconcile chooses the pool-wide or per-repo plan. For keyed pools it
// also returns the order in which to spend any granted starts.
func Reconcile(desired int, ready map[string]int, sessions []Session) (Plan, []string) {
	if ready == nil {
		return ForPool(desired, sessions), nil
	}
	byRepo := map[string][]Session{}
	for _, s := range sessions {
		byRepo[s.Repo] = append(byRepo[s.Repo], s)
	}
	return ForKeys(desired, ready, byRepo)
}

// Starts collects eligible requests for one pass. Open includes sessions
// in pools where starts are blocked or scaling is manual.
type Starts struct {
	Open     int
	requests []CapRequest
	keys     map[string][]string
}

// Request applies the per-session id range limit before host allocation.
func (s *Starts) Request(pool string, priority, wanted, free int, keys []string) {
	if free >= 0 {
		wanted = min(wanted, free)
	}
	if wanted > 0 {
		s.requests = append(s.requests, CapRequest{Pool: pool, Priority: priority, Start: wanted})
		if len(keys) > 0 {
			if s.keys == nil {
				s.keys = map[string][]string{}
			}
			s.keys[pool] = keys
		}
	}
}

// Grant names the repo key for each start, or the empty key on unkeyed pools.
type Grant struct {
	Pool  string
	Count int
	keys  []string
}

// Repo returns the assigned repository or an empty string for an unkeyed slot.
func (g Grant) Repo(i int) string {
	if i < len(g.keys) {
		return g.keys[i]
	}
	return ""
}

// Grants allocates by priority but returns pools in deterministic launch order.
func (s *Starts) Grants(limit int) []Grant {
	counts := CapStarts(s.requests, s.Open, limit)
	var out []Grant
	for _, pool := range slices.Sorted(maps.Keys(counts)) {
		out = append(out, Grant{Pool: pool, Count: counts[pool], keys: s.keys[pool]})
	}
	return out
}
