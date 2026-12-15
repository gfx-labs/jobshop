package sessionmanager

import (
	"context"
	"net"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Single-use sessions (JOB-189). A ticket pool with max_tickets > 0 runs
// sessions that close that many tickets and end ticket_limit. While a
// session's ticket waits on a wait with resume, or a timed defer the
// session made, the session is suspended: its host is stopped and it
// counts toward neither max_sessions nor limits.max_sessions. The
// supervisor resumes it (session/load) when its ticket is ready, oldest
// first. A resume may take the pool one over max_sessions, so a finished
// wait does not queue behind new work, but never past the host limit.

const (
	resolutionTicketLimit = "ticket_limit"
	// resolutionParkedGone ends a suspended session whose parked ticket was
	// closed, deleted or handed to another session.
	resolutionParkedGone = "parked_gone"
)

// HostCounted counts open sessions against the host limit, excluding suspensions.
func (c *Manager) HostCounted(ctx context.Context, cfg *config.Config) int {
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return 0
	}
	return scaleplan.HostCounted(cfg, open)
}

// ticketsWorked is how many tickets the session has closed.
func (r *runner) ticketsWorked(ctx context.Context) int {
	_, f, err := r.c.LoadSession(ctx, r.id)
	if err != nil {
		return 0
	}
	return f.Tickets
}

// markClaimed records the ticket the session just claimed. It counts when
// settleClaimed finds it closed.
func (r *runner) markClaimed(ctx context.Context, id string) {
	err := r.c.UpdateSessionFields(ctx, r.id, func(f *domain.SessionFields) { f.Claimed = id })
	if err != nil {
		r.log.WarnContext(ctx, "record claimed ticket", "ticket", id, "err", err)
	}
}

// settleClaimed counts the claimed ticket against max_tickets once it is
// closed, with any resolution. A ticket the session released (a wait, a
// defer, a drop) counts nothing, and ends a resumed session's exemption
// from being cordoned as surplus. It reports whether the session released
// the ticket, so it may park on it.
func (r *runner) settleClaimed(ctx context.Context) (released bool) {
	_, f, err := r.c.LoadSession(ctx, r.id)
	if err != nil || f.Claimed == "" {
		return false
	}
	ct, err := r.c.Store.Get(ctx, f.Claimed)
	if err == nil && ct.Status == domain.StatusInProgress && ct.Holder == r.id {
		return false // still working it
	}
	closed := err == nil && ct.Status == domain.StatusClosed
	err = r.c.UpdateSessionFields(ctx, r.id, func(f *domain.SessionFields) {
		if closed {
			f.Tickets++
		}
		f.Claimed, f.Resumed = "", false
	})
	if err != nil {
		r.log.WarnContext(ctx, "count closed ticket", "ticket", f.Claimed, "err", err)
	}
	return !closed
}

func (r *runner) parkedTicket(ctx context.Context) string {
	return sessionrun.ParkingTicket(ctx, r.c.Store.List, r.project, r.id, r.c.Clock.Now)
}

// park suspends the session on ticket: it stops the host and keeps the
// session open and out of the slot counts until the supervisor resumes it.
func (r *runner) park(nc net.Conn, ticket string) error {
	err := r.c.UpdateSessionFields(r.ctx, r.id, func(f *domain.SessionFields) {
		f.Suspended, f.Parked, f.Claimed, f.Resumed = true, ticket, "", false
	})
	if err != nil {
		return err
	}
	r.log.InfoContext(r.ctx, "single-use session parked", "ticket", ticket)
	r.lifecycle("park")
	_ = nc.Close()
	r.c.StopHost(r.dir)
	return errSuspended
}

// parkEnd says whether a parked session should end instead of waiting or
// resuming: its pool is drained, or the ticket it waits on is gone.
func (r *runner) parkEnd(ctx context.Context, f domain.SessionFields) (sessionrun.End, bool) {
	if !f.Suspended || f.Parked == "" {
		return sessionrun.End{}, false
	}
	if r.c.Scheduler.Drained(r.pool) {
		return sessionrun.End{Resolution: resolutionDrained}, true
	}
	t, err := r.c.Store.Get(ctx, f.Parked)
	if why := scaleplan.ParkedGone(r.id, f.Parked, t, err); why != "" {
		return sessionrun.End{Resolution: resolutionParkedGone, Reason: why}, true
	}
	return sessionrun.End{}, false
}

// resumeParked takes a session out of suspension; its runner starts the
// host again and loads the conversation. Resumed keeps the scaler from
// cordoning it as surplus while the pool is over max_sessions.
func (c *Manager) resumeParked(ctx context.Context, id string) error {
	err := c.UpdateSessionFields(ctx, id, func(f *domain.SessionFields) {
		f.Suspended, f.Parked, f.Resumed = false, "", true
	})
	if err == nil {
		c.Super.WakeRunner(id)
	}
	return err
}

// ResumeReady resumes the parked sessions of a pool whose ticket is ready,
// oldest first. count is the pool's sessions that take a slot. A resume
// may take the pool to max_sessions + 1, not past it, and hostFree is the
// sessions the host limit still allows (-1 for no limit). It returns how
// many it resumed.
func (c *Manager) ResumeReady(ctx context.Context, name string, p config.Pool, count, hostFree int, parked []scaleplan.Parked) int {
	limit := scaleplan.ResumeLimit(p, count, hostFree, len(parked))
	if limit <= 0 {
		return 0
	}
	ready := sessionrun.ReadyParked(ctx, c.Store.List, p.Project, parked)
	scaleplan.OldestFirst(ready)
	n := 0
	for _, rp := range ready {
		if n == limit {
			break
		}
		if err := c.resumeParked(ctx, rp.ID); err != nil {
			c.Log.WarnContext(ctx, "resume parked session", "pool", name, "session", rp.ID, "err", err)
			continue
		}
		c.ScaleEvent(ctx, name, "resume", rp.ID, c.Scheduler.View(name).Desired)
		n++
	}
	return n
}

// AssignDeferred pre-assigns a ticket a single-use session deferred to a
// future time back to it, so the session can park on it (JOB-189). Other
// pools and plain sessions are unchanged.
func (c *Manager) AssignDeferred(ctx context.Context, t domain.Ticket, session string) {
	if session == "" || t.Status != domain.StatusOpen {
		return
	}
	s, err := c.Store.Get(ctx, session)
	if err != nil || s.Kind != domain.KindSession || s.Status != domain.StatusOpen {
		return
	}
	if p, ok := c.Config().Pools[s.Pool]; !ok || p.MaxTickets == 0 {
		return
	}
	if _, err := c.Store.Update(ctx, "controller", t.ID, store.Update{Holder: &session}); err != nil {
		c.Log.WarnContext(ctx, "assign deferred ticket to its session", "ticket", t.ID, "session", session, "err", err)
	}
}
