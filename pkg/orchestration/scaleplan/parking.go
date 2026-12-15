package scaleplan

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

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
