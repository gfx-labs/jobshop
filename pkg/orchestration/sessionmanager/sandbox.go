package sessionmanager

import (
	"context"
	"errors"
	"fmt"
	"net"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// The mapped uid, home and ACL work lives in execution/session and execution/sandbox (see
// execution/session/home.go for why a mapped user gets a home of its own). The
// controller keeps what needs config and the durable session fields: which
// pool user applies, the slot, and whether the ticket is closed.

// MappedUser is the host uid and gids a session's agent runs as, or ok
// false when its pool has no isolation.user.
func (c *Manager) MappedUser(pool string, slot *int) (uid int, gids []int, ok bool, err error) {
	return session.MappedUser(c.Config().IsolationFor(pool).User, slot)
}

// homes is the mapped users' homes under the controller root.
func (c *Manager) homes() session.Homes {
	return session.Homes{Root: c.Root.Dir, Log: c.Log}
}

// MappedHomeDir is the home for pool's mapped user: one per pool, or one
// per slot with per_session ids so sessions do not share files.
func (c *Manager) MappedHomeDir(pool string, slot *int) string {
	return c.mappedHomeDirIn(c.Config(), pool, slot)
}

// mappedHomeDirIn is MappedHomeDir under cfg.
func (c *Manager) mappedHomeDirIn(cfg *config.Config, pool string, slot *int) string {
	return c.homes().Dir(pool, cfg.IsolationFor(pool).User, slot)
}

// sessionMappedHome returns the mapped user's home for t, prepared, or ""
// when the pool has no isolation.user.
func (c *Manager) sessionMappedHome(t domain.Ticket, f domain.SessionFields) (string, error) {
	uid, gids, ok, err := c.MappedUser(t.Pool, f.Slot)
	if err != nil || !ok {
		return "", err
	}
	cfg := c.Config()
	agent := cfg.Agents[cfg.Pools[t.Pool].Agent]
	home := c.MappedHomeDir(t.Pool, f.Slot)
	if err := c.homes().Prepare(home, uid, gids, agent.Credentials); err != nil {
		return "", err
	}
	return home, nil
}

// RemoveSlotHome deletes a closed per_session session's home (JOB-28).
// Per-pool homes are shared by design and kept. The decision (closed
// session, per_session pool, a slot on the row) is the controller's; the
// deletion is execution/session's.
func (c *Manager) RemoveSlotHome(cfg *config.Config, t domain.Ticket) {
	u := cfg.IsolationFor(t.Pool).User
	if t.Kind != domain.KindSession || t.Status != domain.StatusClosed || u == nil || u.Slots() == 0 {
		return
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil || f.Slot == nil {
		return
	}
	c.homes().RemoveSlot(t.ID, c.Root.SessionDir(t.ID), c.mappedHomeDirIn(cfg, t.Pool, f.Slot))
}

// checkMappedAccess checks every mount source and the cwd are usable by
// the session's mapped uid, so a wrong mode is one clear permanent error.
func (c *Manager) checkMappedAccess(spec host.Spec, slot *int, pool string) error {
	uid, gids, ok, err := c.MappedUser(pool, slot)
	if err != nil || !ok {
		return err
	}
	return c.homes().CheckAccess(spec, uid, gids)
}

// Per-session isolation (#540): see execution/session/slot.go. The slot is part of
// the session's durable fields, so choosing it stays here: NewSession
// holds c.Super.slotMu from the pick until the row is created.

// slotStore reads the slots of open sessions from the store. It
// implements session.SlotSource.
type slotStore struct{ store store.Store }

// UsedSlots is the slots of pool's open sessions.
func (s slotStore) UsedSlots(ctx context.Context, pool string) (map[int]bool, error) {
	open, err := s.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
	if err != nil {
		return nil, err
	}
	used := map[int]bool{}
	for _, t := range open {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil && f.Slot != nil {
			used[*f.Slot] = true
		}
	}
	return used, nil
}

// SlotCapacity is how many more sessions pool may start, or -1 for no
// per-session limit.
func (c *Manager) SlotCapacity(ctx context.Context, cfg *config.Config, pool string) int {
	u := cfg.IsolationFor(pool).User
	if u == nil || u.Slots() == 0 {
		return -1
	}
	n, err := session.FreeSlots(ctx, slotStore{c.Store}, pool, u.Slots())
	if err != nil {
		return 0
	}
	return n
}

// ErrSlotsFull is a pool whose per-session range is all in use.
var ErrSlotsFull = errors.New("per_session range full")

// sessionSlot picks a slot for a new session of pool, or nil when the
// pool does not use per-session ids. Called under c.Super.slotMu by NewSession,
// so two creates cannot pick the same slot.
func (c *Manager) sessionSlot(ctx context.Context, cfg *config.Config, pool string) (*int, error) {
	u := cfg.IsolationFor(pool).User
	if u == nil || u.Slots() == 0 {
		return nil, nil
	}
	s, ok, err := session.AllocSlot(ctx, slotStore{c.Store}, pool, u.Slots())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: pool %s uses all %d per-session ids", ErrSlotsFull, pool, u.Slots())
	}
	return &s, nil
}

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
