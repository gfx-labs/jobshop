package scaleplan

import (
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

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
