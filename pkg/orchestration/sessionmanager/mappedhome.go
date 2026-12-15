package sessionmanager

import (
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"

	host "github.com/gfx-labs/acphost/pkg/acphost"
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
