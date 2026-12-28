package control

import (
	"context"
	"errors"
	"net"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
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

// ticketLister is the read side of the work queue used for session demand.
type ticketLister func(context.Context, store.Filter) ([]domain.Ticket, error)

// scaleDemand counts ready work for the pool and, if keyed, for each
// repo. Work reserved for a parked session cannot go to a new one.
func scaleDemand(ctx context.Context, list ticketLister, name string, p config.Pool, parked []scaleplan.Parked) (int, map[string]int, error) {
	reserved := make(map[string]bool, len(parked))
	for _, ps := range parked {
		reserved[ps.ID] = true
	}
	count := func(f store.Filter) (int, error) {
		f.Project, f.Pool, f.Ready, f.Limit = p.Project, name, true, p.MaxSessions+len(parked)
		ts, err := list(ctx, f)
		return len(slices.DeleteFunc(ts, func(t domain.Ticket) bool { return reserved[t.Holder] })), err
	}
	ready, err := count(store.Filter{})
	if err != nil || len(p.Repos) == 0 {
		return ready, nil, err
	}
	keys := p.RepoKeys()
	byRepo := map[string]int{}
	for _, key := range keys {
		if byRepo[key], err = count(store.Filter{Repo: key}); err != nil {
			return 0, nil, err
		}
	}
	byRepo[""], err = count(store.Filter{RepoNotIn: keys})
	return ready, byRepo, err
}

// readyParked finds each parked session's first ready ticket in the same
// priority order as the ordinary single-holder query. The first match
// per holder supplies the resumption timestamp, not the globally oldest
// ticket. An unsuccessful batch falls back to the original point reads.
func readyParked(ctx context.Context, list ticketLister, project string, parked []scaleplan.Parked) []scaleplan.ReadyParked {
	var ready []scaleplan.ReadyParked
	for batch := range slices.Chunk(parked, 32) {
		if len(batch) > 1 {
			holders := make([]string, 0, len(batch))
			for _, ps := range batch {
				holders = append(holders, ps.ID)
			}
			rows, err := list(ctx, store.Filter{Project: project, Holders: holders, Ready: true, Limit: store.NoLimit})
			if err == nil {
				first := make(map[string]time.Time, len(batch))
				for _, t := range rows {
					if _, ok := first[t.Holder]; !ok {
						first[t.Holder] = t.UpdatedAt
					}
				}
				for _, ps := range batch {
					if at, ok := first[ps.ID]; ok {
						ready = append(ready, scaleplan.ReadyParked{Parked: ps, Since: at.UnixNano()})
					}
				}
				continue
			}
		}
		for _, ps := range batch {
			rows, err := list(ctx, store.Filter{Project: project, Holder: ps.ID, Ready: true, Limit: 1})
			if err == nil && len(rows) > 0 {
				ready = append(ready, scaleplan.ReadyParked{Parked: ps, Since: rows[0].UpdatedAt.UnixNano()})
			}
		}
	}
	return ready
}

// openSessions lists every open session, in all pools. A supervisor pass
// reads it once for the gauges, each pool's scale plan and the host count
// (#1523).
func (c *Controller) openSessions(ctx context.Context) ([]domain.Ticket, error) {
	return c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Limit: store.NoLimit})
}

// poolSessions picks pool's sessions out of open.
func poolSessions(open []domain.Ticket, pool string) []domain.Ticket {
	var out []domain.Ticket
	for _, t := range open {
		if t.Pool == pool {
			out = append(out, t)
		}
	}
	return out
}

// resumeParked takes a session out of suspension; its runner starts the
// host again and loads the conversation. Resumed keeps the scaler from
// cordoning it as surplus while the pool is over max_sessions.
func (c *Controller) resumeParked(ctx context.Context, id string) error {
	err := c.updateSessionFields(ctx, id, func(f *domain.SessionFields) {
		f.Suspended, f.Parked, f.Resumed = false, "", true
	})
	if err == nil {
		c.super.wakeRunner(id)
	}
	return err
}

// resumeReady resumes the parked sessions of a pool whose ticket is ready,
// oldest first. count is the pool's sessions that take a slot. A resume
// may take the pool to max_sessions + 1, not past it, and hostFree is the
// sessions the host limit still allows (-1 for no limit). It returns how
// many it resumed.
func (c *Controller) resumeReady(ctx context.Context, name string, p config.Pool, count, hostFree int, parked []scaleplan.Parked) int {
	limit := scaleplan.ResumeLimit(p, count, hostFree, len(parked))
	if limit <= 0 {
		return 0
	}
	ready := readyParked(ctx, c.store.List, p.Project, parked)
	scaleplan.OldestFirst(ready)
	n := 0
	for _, rp := range ready {
		if n == limit {
			break
		}
		if err := c.resumeParked(ctx, rp.ID); err != nil {
			c.log.WarnContext(ctx, "resume parked session", "pool", name, "session", rp.ID, "err", err)
			continue
		}
		c.scaleEvent(ctx, name, "resume", rp.ID, c.sched.View(name).Desired)
		n++
	}
	return n
}

// assignDeferred pre-assigns a ticket a single-use session deferred to a
// future time back to it, so the session can park on it (JOB-189). Other
// pools and plain sessions are unchanged.
func (c *Controller) assignDeferred(ctx context.Context, t domain.Ticket, session string) {
	if session == "" || t.Status != domain.StatusOpen {
		return
	}
	s, err := c.store.Get(ctx, session)
	if err != nil || s.Kind != domain.KindSession || s.Status != domain.StatusOpen {
		return
	}
	if p, ok := c.config().Pools[s.Pool]; !ok || p.MaxTickets == 0 {
		return
	}
	if _, err := c.store.Update(ctx, "controller", t.ID, store.Update{Holder: &session}); err != nil {
		c.log.WarnContext(ctx, "assign deferred ticket to its session", "ticket", t.ID, "session", session, "err", err)
	}
}

// ticketsWorked is how many tickets the session has closed.
func (r *runner) ticketsWorked(ctx context.Context) int {
	_, f, err := r.c.loadSession(ctx, r.id)
	if err != nil {
		return 0
	}
	return f.Tickets
}

// markClaimed records the ticket the session just claimed. It counts when
// settleClaimed finds it closed.
func (r *runner) markClaimed(ctx context.Context, id string) {
	err := r.c.updateSessionFields(ctx, r.id, func(f *domain.SessionFields) { f.Claimed = id })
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
	_, f, err := r.c.loadSession(ctx, r.id)
	if err != nil || f.Claimed == "" {
		return false
	}
	ct, err := r.c.store.Get(ctx, f.Claimed)
	if err == nil && ct.Status == domain.StatusInProgress && ct.Holder == r.id {
		return false // still working it
	}
	closed := err == nil && ct.Status == domain.StatusClosed
	err = r.c.updateSessionFields(ctx, r.id, func(f *domain.SessionFields) {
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

// parkedTicket is the open ticket this session is waiting for: one that
// waits with resume for it, or one it deferred to a future time. "" if none.
func (r *runner) parkedTicket(ctx context.Context) string {
	kinds := []domain.Kind{domain.KindTask, domain.KindStep}
	proj := r.project()
	// A wait with resume names the session in the ticket's fields.
	ts, err := r.c.store.List(ctx, store.Filter{
		Project: proj, Kinds: kinds, Status: domain.StatusOpen, Query: r.id, Limit: store.NoLimit,
	})
	if err != nil {
		return ""
	}
	for _, t := range ts {
		if w := domain.WaitOf(t); w != nil && w.Resume && w.Session == r.id {
			return t.ID
		}
	}
	// A timed defer the session made is assigned back to it.
	ts, err = r.c.store.List(ctx, store.Filter{Project: proj, Kinds: kinds, Status: domain.StatusOpen, Holder: r.id})
	if err != nil {
		return ""
	}
	at := r.c.now()
	for _, t := range ts {
		if domain.WaitOf(t) == nil && t.DeferUntil.After(at) {
			return t.ID
		}
	}
	return ""
}

// park suspends the session on ticket: it stops the host and keeps the
// session open and out of the slot counts until the supervisor resumes it.
func (r *runner) park(nc net.Conn, ticket string) error {
	err := r.c.updateSessionFields(r.ctx, r.id, func(f *domain.SessionFields) {
		f.Suspended, f.Parked, f.Claimed, f.Resumed = true, ticket, "", false
	})
	if err != nil {
		return err
	}
	r.log.InfoContext(r.ctx, "single-use session parked", "ticket", ticket)
	r.lifecycle("park")
	_ = nc.Close()
	r.c.stopHost(r.dir)
	return errSuspended
}

// parkEnd says whether a parked session should end instead of waiting or
// resuming: its pool is drained, or the ticket it waits on is gone.
func (r *runner) parkEnd(ctx context.Context, f domain.SessionFields) (sessionEnd, bool) {
	if !f.Suspended || f.Parked == "" {
		return sessionEnd{}, false
	}
	if r.c.sched.Drained(r.pool) {
		return sessionEnd{resolution: resolutionDrained}, true
	}
	t, err := r.c.store.Get(ctx, f.Parked)
	if why := scaleplan.ParkedGone(r.id, f.Parked, t, err); why != "" {
		return sessionEnd{resolution: resolutionParkedGone, reason: why}, true
	}
	return sessionEnd{}, false
}

// errSuspended: a pre-started chat's host was stopped while idle; the
// session stays open and the runner waits for a message (#606).
var errSuspended = errors.New("session suspended")

// prestarted: the session is a pre-started attention chat.
func (r *runner) prestarted() bool {
	_, f, err := r.c.loadSession(r.ctx, r.id)
	return err == nil && f.Prestart
}

// suspend stops an idle pre-started chat's host and keeps the session
// open, so it takes no memory until someone clicks or writes. The next
// session() resumes the conversation with session/load and the journal
// keeps the transcript Desk replays.
func (r *runner) suspend(nc net.Conn) error {
	if err := r.c.updateSessionFields(r.ctx, r.id, func(f *domain.SessionFields) { f.Suspended = true }); err != nil {
		return err
	}
	r.log.InfoContext(r.ctx, "suspending idle attention chat")
	r.lifecycle("suspend")
	_ = nc.Close()
	r.c.stopHost(r.dir)
	return errSuspended
}

// suspended waits while the session is suspended: until a message for
// it arrives, attention.chat resumes it, or it closes. False when the
// runner is stopping.
func (r *runner) suspended() bool {
	for {
		t, err := r.c.store.Get(r.ctx, r.id)
		if err == nil {
			f, _ := domain.DecodeFields[domain.SessionFields](t)
			if t.Status == domain.StatusClosed || !f.Suspended {
				return true
			}
			if f.Parked != "" {
				// A parked single-use session (JOB-189) resumes when the
				// supervisor finds a free slot, not for a message. It ends
				// at once when its ticket or pool is gone.
				if _, ended := r.parkEnd(r.ctx, f); ended {
					return true
				}
			} else if hasTriggeringMessage(r.c.inbox(r.ctx, r.id, r.pool, false)) {
				if err := r.c.updateSessionFields(r.ctx, r.id, func(f *domain.SessionFields) { f.Suspended = false }); err == nil {
					return true
				}
			}
		}
		select {
		case <-r.ctx.Done():
			return false
		case <-r.restartWake:
		case <-r.c.after(r.c.opt.Poll):
		}
	}
}
