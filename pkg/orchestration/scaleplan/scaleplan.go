// Package scaleplan decides how many sessions a pool wants and which to
// cordon, lift or start (#281). Scheduler owns the state across passes.
// The controller reads sessions, persists overrides and applies the plan.
package scaleplan

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// DefaultScaleDownAfter is the stabilization window when the pool sets
// none.
const DefaultScaleDownAfter = 10 * time.Minute

// Sample is one raw recommendation, kept for the stabilization window.
type Sample struct {
	At time.Time
	N  int
}

// Desired is clamp(min, max, demand) held at its highest value over
// the scale-down window, so a burst does not start and stop sessions in a
// loop. Scale up is immediate. hist is the pool's samples, pruned and
// appended in place.
func Desired(p config.Pool, demand int, now time.Time, hist []Sample) (int, []Sample) {
	rec := min(max(demand, p.MinSessions), p.MaxSessions)
	window := config.Duration(p.ScaleDownAfter, DefaultScaleDownAfter)
	hist = slices.DeleteFunc(hist, func(s Sample) bool { return now.Sub(s.At) >= window })
	hist = append(hist, Sample{At: now, N: rec})
	out := 0
	for _, s := range hist {
		out = max(out, s.N)
	}
	// A reload that lowers max_sessions applies at once, not after the window.
	return min(out, p.MaxSessions), hist
}

// Session is the reconciler's view of one open session.
type Session struct {
	ID        string
	Idle      bool // holds no ticket
	LastClaim time.Time
	Created   time.Time
	Cordon    string // store.Cordon reason, "" when in rotation
	// Repo is the pool repo key the session serves (JOB-207), "" for the
	// pool's default repo.
	Repo string
	// Exempt: a session resumed from a park (JOB-189). It holds a slot but
	// is never cordoned for being surplus, so a pool one over its
	// max_sessions does not cordon it.
	Exempt bool
}

// Plan is what one pool needs this tick.
type Plan struct {
	Cordon   []string // move to CordonScale
	Uncordon []string // scale cordons to lift
	Start    int      // new sessions wanted, before brakes and the host cap
}

// ForPool compares desired with the sessions in rotation. Surplus is
// cordoned idle first, then least recent claim, then oldest host. A
// shortfall first lifts scale cordons (the session is already warm) and
// starts the rest. Manual and drain cordons are never lifted here.
func ForPool(desired int, sessions []Session) Plan {
	var active, scaled []Session
	exempt := 0
	for _, s := range sessions {
		if s.Exempt && s.Cordon == "" {
			exempt++
			continue
		}
		switch s.Cordon {
		case "":
			active = append(active, s)
		case domain.CordonScale:
			scaled = append(scaled, s)
		}
	}
	var p Plan
	if n := len(active) - desired; n > 0 {
		slices.SortStableFunc(active, func(a, b Session) int {
			if a.Idle != b.Idle {
				if a.Idle {
					return -1
				}
				return 1
			}
			return cmp.Or(a.LastClaim.Compare(b.LastClaim), a.Created.Compare(b.Created), cmp.Compare(a.ID, b.ID))
		})
		for _, s := range active[:n] {
			p.Cordon = append(p.Cordon, s.ID)
		}
		return p
	}
	short := desired - len(active) - exempt
	// Lift the busiest first: a working session is the furthest from ending.
	slices.SortStableFunc(scaled, func(a, b Session) int {
		if a.Idle != b.Idle {
			if a.Idle {
				return 1
			}
			return -1
		}
		return b.LastClaim.Compare(a.LastClaim)
	})
	for _, s := range scaled {
		if short <= 0 {
			break
		}
		p.Uncordon = append(p.Uncordon, s.ID)
		short--
	}
	p.Start = max(short, 0)
	return p
}

// CapRequest is one pool's wish to start sessions under the host cap.
type CapRequest struct {
	Pool     string
	Priority int
	Start    int
}

// CapStarts grants starts in priority order (lower first, then name) until
// open plus granted reaches limit. limit 0 means no cap.
func CapStarts(reqs []CapRequest, open, limit int) map[string]int {
	out := map[string]int{}
	slices.SortStableFunc(reqs, func(a, b CapRequest) int {
		return cmp.Or(cmp.Compare(a.Priority, b.Priority), cmp.Compare(a.Pool, b.Pool))
	})
	room := limit - open
	for _, r := range reqs {
		n := r.Start
		if limit > 0 {
			n = max(min(n, room), 0)
			room -= n
		}
		if n > 0 {
			out[r.Pool] = n
		}
	}
	return out
}

// ReadyChan is the channel the next wake of pool closes.
func (s *Scheduler) ReadyChan(pool string) <-chan struct{} {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	ch, ok := s.readyWakes[pool]
	if !ok {
		if s.readyWakes == nil {
			s.readyWakes = map[string]chan struct{}{}
		}
		ch = make(chan struct{})
		s.readyWakes[pool] = ch
	}
	return ch
}

// WakePool ends the idle wait of every runner of pool.
func (s *Scheduler) WakePool(pool string) {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if ch := s.readyWakes[pool]; ch != nil {
		close(ch)
		delete(s.readyWakes, pool)
	}
}

// WakeAllPools wakes every pool. A close can unblock a ticket of another
// pool, and a reload can change resource caps, so those wake them all.
func (s *Scheduler) WakeAllPools() {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	for pool, ch := range s.readyWakes {
		close(ch)
		delete(s.readyWakes, pool)
	}
}

// ForKeys plans a pool keyed by repo (JOB-207). desired is the pool's
// total. ready holds the ready tickets per repo key, with an entry for
// every key the pool has, "" (the default sessions) included. sessions
// groups the open sessions by key. A group whose key is not in ready
// (dropped from the pool) wants none, so it is cordoned and drains.
//
// desired is split over the keys by demand (ready plus working
// sessions), one at a time in key order, so no repo starves while
// another has work queued. What is left (min_sessions, a stabilization
// hold) keeps the sessions each key has in rotation, then goes to the
// default key. Each key is then planned by ForPool. starts lists the key
// of each session to start, interleaved, so a host cap granting fewer
// starts than wanted still spreads them over the keys.
func ForKeys(desired int, ready map[string]int, sessions map[string][]Session) (plan Plan, starts []string) {
	keys := slices.Sorted(maps.Keys(ready))
	demand := map[string]int{}
	active := map[string]int{}
	for _, k := range keys {
		demand[k] = ready[k]
		for _, s := range sessions[k] {
			if !s.Idle {
				demand[k]++
			}
			if s.Cordon == "" {
				active[k]++
			}
		}
	}
	split := map[string]int{}
	left := desired
	fill := func(want map[string]int) {
		for left > 0 {
			gave := false
			for _, k := range keys {
				if left > 0 && split[k] < want[k] {
					split[k]++
					left--
					gave = true
				}
			}
			if !gave {
				return
			}
		}
	}
	fill(demand)
	fill(active)
	if _, ok := ready[""]; ok {
		split[""] += left
	}
	perKey := map[string]int{}
	all := slices.Sorted(maps.Keys(sessions))
	all = slices.Compact(slices.Sorted(slices.Values(append(all, keys...))))
	for _, k := range all {
		kp := ForPool(split[k], sessions[k])
		plan.Cordon = append(plan.Cordon, kp.Cordon...)
		plan.Uncordon = append(plan.Uncordon, kp.Uncordon...)
		plan.Start += kp.Start
		perKey[k] = kp.Start
	}
	for len(starts) < plan.Start {
		for _, k := range all {
			if perKey[k] > 0 {
				starts = append(starts, k)
				perKey[k]--
			}
		}
	}
	return plan, starts
}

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
