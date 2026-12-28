package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
)

// defaultWALBytes is SQLite's own automatic checkpoint size: 1000 pages of
// 4 KiB.
const defaultWALBytes = 4 << 20

// hardWALFactor times the soft limit is the WAL size at which the
// background checkpoint stops being PASSIVE and truncates the file.
const hardWALFactor = 16

// checkpointer moves the WAL into the database file off the writer
// connection (#1517). SQLite's automatic checkpoint runs inside the COMMIT
// that crosses wal_autocheckpoint, so the one writer connection held the
// writer for the page copy and fsync (1.2s on 2026-12-27, 1.25s on
// 2026-12-16). The writer has wal_autocheckpoint=0; a commit that leaves
// the WAL past the soft limit wakes a loop that runs
// PRAGMA wal_checkpoint on its own connection. PASSIVE neither blocks the
// writer nor waits for readers, so it copies what no reader needs and
// returns.
//
// PASSIVE cannot shrink the WAL when a reader still sits on an old
// snapshot; the file then keeps growing. At hard (hardWALFactor times soft)
// the loop runs TRUNCATE once to cap it. TRUNCATE takes the writer lock
// while it waits for readers (at most the connection's busy_timeout), which
// is why it is not the default.
type checkpointer struct {
	path       string
	soft, hard int64
	log        *slog.Logger

	startOnce sync.Once
	kick      chan struct{}
	cancel    context.CancelFunc
	done      chan struct{}
	started   atomic.Bool

	// gen is odd while a checkpoint runs and changes with each one, so a
	// commit can tell its own checkpoint from the background one.
	gen atomic.Int64
	// commits counts writer COMMITs in flight. A checkpoint that starts
	// under one competes with it for the disk (both fsync), so run defers
	// until the commit ends; its notify wakes the loop again (#1520).
	commits atomic.Int32
	// deferred counts runs skipped for a commit in flight (tests).
	deferred atomic.Int64
	// runs counts finished checkpoints; ran wakes a waiter (tests).
	runs atomic.Int64
	ran  chan struct{}
	// skipBelow is the WAL size under which notify does not wake the loop:
	// after a checkpoint that could not finish (a reader pins the WAL), the
	// file stays large, and a wake per commit would only repeat it.
	skipBelow atomic.Int64
}

// walSuffix names the write-ahead log beside the database file.
const walSuffix = "-wal"

func newCheckpointer(path string, soft int64, log *slog.Logger) *checkpointer {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &checkpointer{
		path: path, soft: soft, hard: soft * hardWALFactor, log: log,
		kick: make(chan struct{}, 1), ran: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
}

// openCheckpointDB opens the connection the loop uses. busy_timeout bounds
// both a PASSIVE run that meets another checkpoint and how long TRUNCATE
// holds the writer.
func openCheckpointDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(1000)&_pragma=wal_autocheckpoint(0)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(0)
	db.SetConnMaxLifetime(0)
	return db, nil
}

func (c *checkpointer) walSize() int64 {
	fi, err := os.Stat(c.path + walSuffix)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// notify is called after a commit. It stats the WAL (cheap) and wakes the
// loop when the WAL is past the soft limit.
func (c *checkpointer) notify(db *sql.DB) {
	size := c.walSize()
	if size < c.soft || size < c.skipBelow.Load() {
		return
	}
	c.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		c.cancel = cancel
		c.started.Store(true)
		go c.loop(ctx, db)
	})
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

func (c *checkpointer) loop(ctx context.Context, db *sql.DB) {
	defer close(c.done)
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.kick:
		}
		c.run(ctx, db)
	}
}

// run checkpoints once.
func (c *checkpointer) run(ctx context.Context, db *sql.DB) {
	size := c.walSize()
	mode := "PASSIVE"
	if size >= c.hard {
		mode = "TRUNCATE"
	} else if c.commits.Load() > 0 {
		// The commit's notify kicks the loop once it ends, while the WAL
		// is still past the soft limit. Past the hard limit the file must
		// shrink, so that run does not wait.
		c.deferred.Add(1)
		return
	}
	c.gen.Add(1)
	// Columns: busy (the checkpoint could not complete), frames in the
	// WAL, frames copied.
	var busy, frames, copied int
	err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint("+mode+")").Scan(&busy, &frames, &copied)
	c.gen.Add(1)
	switch {
	case err != nil:
		if ctx.Err() == nil {
			c.log.WarnContext(ctx, "sqlite wal checkpoint", "mode", mode, "err", err)
		}
		c.skipBelow.Store(c.walSize() + c.soft)
	case busy != 0 || copied < frames:
		// A reader holds the WAL: wait for another soft limit of growth.
		c.skipBelow.Store(c.walSize() + c.soft)
	default:
		c.skipBelow.Store(0)
	}
	c.runs.Add(1)
	select {
	case c.ran <- struct{}{}:
	default:
	}
}

// overlapped reports whether a background checkpoint ran, or was running,
// between the two gen reads.
func overlapped(before, after int64) bool { return before != after || before%2 != 0 }

// stop ends the loop and waits for it.
func (c *checkpointer) stop() {
	if c.started.Load() {
		c.cancel()
		<-c.done
	}
}

// walPragmas are the writer connection's WAL settings when checkpoints run
// elsewhere. journal_size_limit trims the file back after a checkpoint has
// let the WAL restart, so its size tracks the live part and notify can use
// it. Half the soft limit, so a trimmed file is never already at the limit.
func walPragmas(soft int64) string {
	return fmt.Sprintf("&_pragma=wal_autocheckpoint(0)&_pragma=journal_size_limit(%d)", soft/2)
}
