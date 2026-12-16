package scaleplan

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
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

// Parked identifies a suspended session with reserved work.
type Parked struct{ ID string }

// Classify separates sessions that consume capacity from parked reservations.
func Classify(open []domain.Ticket, held map[string]bool) (sessions []Session, working int, parked []Parked) {
	out := make([]Session, 0, len(open))
	for _, t := range open {
		s := Session{ID: t.ID, Created: t.CreatedAt, LastClaim: t.CreatedAt}
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
			if f.Suspended {
				if f.Parked != "" {
					parked = append(parked, Parked{ID: t.ID})
				}
				continue
			}
			s.Exempt = f.Resumed
			s.Repo = f.Repo
			// Stored by the runner (JOB-196), so the least recently used
			// order survives a controller restart.
			if f.LastClaim != nil {
				s.LastClaim = *f.LastClaim
			}
			if f.Cordoned != nil {
				s.Cordon = f.Cordoned.Reason
			}
		}
		s.Idle = !held[t.ID]
		if !s.Idle {
			working++
		}
		out = append(out, s)
	}
	return out, working, parked
}

// A runner gets three restarts. The third failed session pauses its pool.
const (
	RestartLimit    = 3
	RestartWindow   = 10 * time.Minute
	PoolCrashLimit  = 3
	poolCrashWindow = 10 * time.Minute
)

// Runner restarts and pool failures use separate sliding windows and limits.
func recordCrash(times []time.Time, now time.Time, window time.Duration) []time.Time {
	recent := slices.DeleteFunc(times, func(t time.Time) bool { return now.Sub(t) >= window })
	return append(recent, now)
}

// RunnerCrash records an interruption and reports whether restarts are exhausted.
func RunnerCrash(history []time.Time, now time.Time) ([]time.Time, bool) {
	recent := recordCrash(history, now, RestartWindow)
	return recent, len(recent) > RestartLimit
}

// PoolCrash resets the failure window when the pool enters a pause.
func PoolCrash(history []time.Time, now time.Time) ([]time.Time, bool) {
	recent := recordCrash(history, now, poolCrashWindow)
	if len(recent) >= PoolCrashLimit {
		return nil, true
	}
	return recent, false
}

// Counted is how many of open take a slot: a suspended session
// takes none, whatever suspended it (JOB-189).
func Counted(open []domain.Ticket) int {
	n := 0
	for _, t := range open {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil && f.Suspended {
			continue
		}
		n++
	}
	return n
}

// HostCounted is the sessions that count toward limits.max_sessions: open,
// not suspended, in a configured ticket pool (the scaler's own count).
func HostCounted(cfg *config.Config, open []domain.Ticket) int {
	n := 0
	for _, t := range open {
		if p, ok := cfg.Pools[t.Pool]; ok && !p.Chat() {
			n += Counted([]domain.Ticket{t})
		}
	}
	return n
}

// ParkedGone says why a parked session has nothing to resume for; ""
// while the ticket still waits or is the session's to claim.
func ParkedGone(session, ticket string, t domain.Ticket, err error) string {
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return fmt.Sprintf("parked ticket %s is gone", ticket)
	case err != nil:
		return ""
	case t.Status == domain.StatusClosed:
		return fmt.Sprintf("parked ticket %s was closed (%s)", ticket, t.Resolution)
	}
	if w := domain.WaitOf(t); w != nil {
		if w.Resume && w.Session == session {
			return ""
		}
		return fmt.Sprintf("parked ticket %s no longer waits to resume this session", ticket)
	}
	if t.Holder != session {
		// The wait ended with the ticket back in the pool (or on another
		// session): nothing is assigned to this one.
		return fmt.Sprintf("parked ticket %s is no longer assigned to this session", ticket)
	}
	return ""
}

// ReadyParked is a parked session whose ticket is ready to claim.
type ReadyParked struct {
	Parked
	Since int64 // when the ticket became ready, for oldest first
}

// ResumeLimit allows one extra session in a pool, never on the host.
func ResumeLimit(p config.Pool, count, hostFree, parked int) int {
	limit := parked
	if p.MaxSessions > 0 {
		limit = min(limit, p.MaxSessions-count+1)
	}
	if hostFree >= 0 {
		limit = min(limit, hostFree)
	}
	return max(0, limit)
}

// OldestFirst orders all candidates. A failed resume must not consume a slot.
func OldestFirst(ready []ReadyParked) {
	slices.SortStableFunc(ready, func(a, b ReadyParked) int {
		return cmp.Or(cmp.Compare(a.Since, b.Since), cmp.Compare(a.ID, b.ID))
	})
}
