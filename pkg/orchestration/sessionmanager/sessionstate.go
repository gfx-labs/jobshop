package sessionmanager

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
)

// Session list state (JOB-32). session.list used to walk every session
// directory and read the exit file and journal tail of every closed
// session on each request. A closed session's host state no longer
// changes, so it is saved on the ticket when the session ends, and the
// directory walk for orphaned hosts runs once per housekeeping pass.
// Liveness of open sessions is still read at request time: a stored
// value goes stale on a host crash or controller restart.

// SessionScanner shares cached orphan and prune state with all requests.
func (c *Manager) SessionScanner() sessionrun.Scanner {
	return sessionrun.Scanner{
		State: &c.Super.scan, Store: c.Store, Log: c.Log,
		Dir: c.Root.SessionDir, HostAlive: c.HostAlive, Now: c.Clock.Now,
	}
}

// saveEnded stores the host state of a session that just ended.
func (c *Manager) saveEnded(ctx context.Context, id string) {
	e := sessionrun.HostEnded(c.Root.SessionDir(id))
	if err := c.UpdateSessionFields(ctx, id, func(f *domain.SessionFields) { f.Ended = &e }); err != nil {
		c.Log.WarnContext(ctx, "save ended session state", "session", id, "err", err)
	}
}

// ScanSessions walks the session directories: it keeps the ids with a live
// host and no open session ticket, and fills Ended on closed sessions that
// ended before it was recorded. It is a housekeeping step, not a tick
// step (JOB-221): it does file I/O for every session directory ever made
// (thousands) and, until Ended is filled, reads the journal tail of closed
// sessions, which can decompress a whole journal. Under tickMu it held the
// pass for up to 31s while the host was under CPU pressure. A scan at or
// over the slow tick threshold logs "slow scan_sessions" with the
// substep times.
func (c *Manager) ScanSessions(ctx context.Context, threshold time.Duration, hook func(string)) {
	c.SessionScanner().Scan(ctx, threshold, hook, c.saveEnded)
}
