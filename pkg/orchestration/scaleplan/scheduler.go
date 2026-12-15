package scaleplan

import (
	"cmp"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// Scheduler owns the pool state shared by supervisor passes, runners and
// admin requests. Its zero value is ready for use.
type Scheduler struct {
	mu          sync.Mutex
	targets     map[string]int
	drained     map[string]bool
	scales      map[string]recommendation
	crashes     map[string]crashLoop
	quarantined map[string]string

	// A ready wake need not wait for an override to reach disk.
	readyMu    sync.Mutex
	readyWakes map[string]chan struct{}
}

type recommendation struct {
	history []Sample
	desired int
}

// DrainAll is the persisted drain key for every pool.
const DrainAll = "*"

// Overrides is the part of scheduler state that survives a restart.
type Overrides struct {
	Targets map[string]int `json:"targets,omitempty"`
	Drained []string       `json:"drained,omitempty"`
}

// Restore applies saved overrides at startup.
func (s *Scheduler) Restore(st Overrides) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.targets = maps.Clone(st.Targets)
	s.drained = make(map[string]bool, len(st.Drained))
	for _, pool := range st.Drained {
		s.drained[pool] = true
	}
}

// SetTarget and SetDrain serialize changes through the controller's save
// call so concurrent changes cannot overwrite a newer file. A failed save
// leaves the change in memory. The callback must not reenter the scheduler.
func (s *Scheduler) overridesLocked() Overrides {
	return Overrides{Targets: maps.Clone(s.targets), Drained: slices.Sorted(maps.Keys(s.drained))}
}

// SetTarget sets a manual target, or restores automatic scaling for nil.
func (s *Scheduler) SetTarget(pool string, target *int, save func(Overrides) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if target == nil {
		delete(s.targets, pool)
	} else {
		if s.targets == nil {
			s.targets = map[string]int{}
		}
		s.targets[pool] = *target
	}
	return save(s.overridesLocked())
}

// SetDrain changes one pool's drain. An empty pool drains or undrains all.
func (s *Scheduler) SetDrain(pool string, drain bool, save func(Overrides) error) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case drain:
		if s.drained == nil {
			s.drained = map[string]bool{}
		}
		s.drained[cmp.Or(pool, DrainAll)] = true
	case pool == "":
		clear(s.drained)
	default:
		delete(s.drained, pool)
	}
	st := s.overridesLocked()
	return st.Drained, save(st)
}

// Drained reports whether sessions of pool should take no new work.
func (s *Scheduler) Drained(pool string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.drained[DrainAll] || (pool != "" && s.drained[pool])
}

// View reports the last recommendation and current overrides together.
type View struct {
	Desired int
	Drained bool
	Target  *int
}

// View snapshots the desired count, override and effective drain state.
func (s *Scheduler) View(pool string) View {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := View{Desired: s.scales[pool].desired, Drained: s.drained[DrainAll] || s.drained[pool]}
	if t, ok := s.targets[pool]; ok {
		v.Target = &t
	}
	return v
}

// Recommend updates the recommendation and history under the same lock.
func (s *Scheduler) Recommend(pool string, p config.Pool, demand, open int, now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.scales == nil {
		s.scales = map[string]recommendation{}
	}
	r := s.scales[pool]
	r.desired, r.history = s.overrideLocked(pool, p).Recommend(p, demand, open, now, r.history)
	s.scales[pool] = r
	return r.desired
}

// WarmFloor applies the same overrides as Recommend to the idle floor.
func (s *Scheduler) WarmFloor(pool string, p config.Pool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.overrideLocked(pool, p).WarmFloor(p)
}

func (s *Scheduler) overrideLocked(pool string, p config.Pool) Target {
	t, ok := s.targets[pool]
	return Override(p, s.drained[DrainAll] || s.drained[pool], t, ok)
}
