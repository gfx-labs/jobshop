package control

import (
	"context"
	"math"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Session list state (JOB-32). session.list used to walk every session
// directory and read the exit file and journal tail of every closed
// session on each request. A closed session's host state no longer
// changes, so it is saved on the ticket when the session ends, and the
// directory walk for orphaned hosts runs once per supervisor pass.
// Liveness of open sessions is still read at request time: a stored
// value goes stale on a host crash or controller restart.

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
	tm := sessionrun.BeginScan(c.now, c.scanHook)
	defer func() { tm.Report(ctx, c.log, c.slowScan()) }()
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress}, Limit: math.MaxInt32})
	tm.Mark(&tm.ListOpen, "list_open")
	if err != nil {
		return
	}
	closed := c.newClosedSessions()
	// Until Ended is filled the closed tickets are needed for the backfill
	// anyway: read them once before the walk, so the walk does not read one
	// ticket per directory (#1345).
	c.sessScanMu.Lock()
	done := c.endedFilled
	c.sessScanMu.Unlock()
	var listErr error
	if !done {
		listErr = closed.load(ctx)
		tm.Mark(&tm.ListClosed, "list_closed")
	}
	orphans := c.orphansWith(ctx, open, closed, tm.Directory)
	tm.Mark(&tm.Walk, "walk")
	tm.Orphans = len(orphans)
	c.sessScanMu.Lock()
	c.sessOrphans = orphans
	c.sessScanned = true
	c.sessScanMu.Unlock()
	if !done && listErr == nil {
		defer tm.Mark(&tm.Backfill, "backfill")
		if tm.FillEnded(ctx, orphans, closed.list, c.saveEnded) {
			c.sessScanMu.Lock()
			c.endedFilled = true
			c.sessScanMu.Unlock()
		}
	}
}

// slowScan is the scan length that gets a log line: the slow tick
// threshold.
func (c *Controller) slowScan() time.Duration {
	if c.probe != nil {
		return c.probe.Threshold
	}
	return tickprobe.DefaultThreshold
}

// scannedOrphans returns the last pass's orphaned host ids. Before the
// first pass it walks the directories itself.
func (c *Controller) scannedOrphans(ctx context.Context, open []domain.Ticket) []string {
	c.sessScanMu.Lock()
	ids, ok := slices.Clone(c.sessOrphans), c.sessScanned
	c.sessScanMu.Unlock()
	if !ok {
		return c.orphans(ctx, open)
	}
	return ids
}
