package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
)

// Session list state (JOB-32). session.list used to walk every session
// directory and read the exit file and journal tail of every closed
// session on each request. A closed session's host state no longer
// changes, so it is saved on the ticket when the session ends, and the
// directory walk for orphaned hosts runs once per housekeeping pass.
// Liveness of open sessions is still read at request time: a stored
// value goes stale on a host crash or controller restart.

func (c *Controller) sessionScanner() sessionrun.Scanner {
	alive := c.hostAlive
	if alive == nil {
		alive = session.HostAlive
	}
	return sessionrun.Scanner{
		State: &c.sessionScan, Store: c.store, Log: c.log,
		Dir: c.root.SessionDir, HostAlive: alive, Now: c.now,
	}
}

// saveEnded stores the host state of a session that just ended.
func (c *Controller) saveEnded(ctx context.Context, id string) {
	e := sessionrun.HostEnded(c.root.SessionDir(id))
	if err := c.updateSessionFields(ctx, id, func(f *domain.SessionFields) { f.Ended = &e }); err != nil {
		c.log.WarnContext(ctx, "save ended session state", "session", id, "err", err)
	}
}

// scanSessions walks the session directories: it keeps the ids with a live
// host and no open session ticket, and fills Ended on closed sessions that
// ended before it was recorded. It is a housekeeping step, not a tick
// step (JOB-221): it does file I/O for every session directory ever made
// (thousands) and, until Ended is filled, reads the journal tail of closed
// sessions, which can decompress a whole journal. Under tickMu it held the
// pass for up to 31s while the host was under CPU pressure. A scan at or
// over the slow tick threshold logs "slow scan_sessions" with the
// substep times.
func (c *Controller) scanSessions(ctx context.Context) {
	c.sessionScanner().Scan(ctx, c.slowScan(), c.scanHook, c.saveEnded)
}

// slowScan is the scan length that gets a log line: the slow tick
// threshold.
func (c *Controller) slowScan() time.Duration {
	if c.probe != nil {
		return c.probe.Threshold
	}
	return tickprobe.DefaultThreshold
}
