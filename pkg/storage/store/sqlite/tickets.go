package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqldb"
)

// Options configures Open.
type Options struct {
	// Now overrides the clock, for tests.
	Now func() time.Time
	// Prefix maps a project to its id prefix. Default: the project name.
	Prefix func(project string) string
	// IDs picks a project's id generator (JOB-57). Default: sonyflake.
	IDs func(project string) ids.Spec
	// OnCommit, if set, runs after every committed write transaction.
	// The controller uses it to wake events.subscribe (#147).
	OnCommit func()
	// Concurrent opens with deferred transactions and several
	// connections, so writers are not serialized up front (#406). Tests
	// use it to check claims do not depend on a single-writer database.
	// Only these databases rerun a transaction on SQLITE_BUSY.
	Concurrent bool
}

// Store is the SQLite ticket store (JOB-42). In production writes run
// on one connection with BEGIN IMMEDIATE, so they never lose a lock
// race and are not retried; reads outside a transaction use a separate
// query-only pool (#742). Claims and sweeps still re-check their
// conditions in the same statement (#406), which the Concurrent test
// mode exercises.
type Store struct {
	*ticketstore.Core
	db *sql.DB
	q  *sqldb.Queries
	// rdb and rq serve reads outside a transaction.
	rdb *sql.DB
	rq  *sqldb.Queries
	// wc and rc are the statement caches of db and rdb (#433).
	wc, rc *stmtCache
	reg    *registry
	// busyRetry reruns a transaction on SQLITE_BUSY (Concurrent only).
	busyRetry bool
	commit    func()
	// wlog records who queues for and holds the writer (#1273).
	wlog writerLog
}

var _ store.Store = (*Store)(nil)

// newStore returns a store over the writer db and the reader pool rdb
// (nil: read on db). Close closes both.
func newStore(db, rdb *sql.DB, opt Options) (*Store, error) {
	s := &Store{
		db: db, wc: newStmtCache(db), reg: &registry{}, busyRetry: opt.Concurrent,
		commit: opt.OnCommit,
	}
	s.q = s.wc.bind(db)
	s.rdb, s.rc, s.rq = db, s.wc, s.q
	if rdb != nil {
		s.rdb, s.rc = rdb, newStmtCache(rdb)
		s.rq = s.rc.bind(rdb)
	}
	var err error
	s.Core, err = ticketstore.New(db, ticketstore.Backend{
		Reader: s.rq, Write: s.sqlTx, Candidate: s.claimCandidate, Each: s.each,
		Bind: func(tx *sql.Tx) ticketstore.Queries { return s.wc.bind(tx) }, Constraint: classifyErr, PrecheckLeases: true,
	}, opt.Now, opt.Prefix, opt.IDs)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error {
	if s.rdb != s.db {
		_ = s.rdb.Close()
	}
	return s.db.Close()
}

// busyTries bounds how often tx reruns a transaction that lost a write
// race. Only Concurrent databases hit it.
const busyTries = 16

// sqlTx runs fn in a write transaction, rerunning it when it loses a
// write race. Collections (#579) use it with plain SQL.
func (s *Store) sqlTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	var err error
	for try := range busyTries {
		if err = s.txOnce(ctx, fn); !s.isBusy(err) {
			break
		}
		// Rerunning at once lets the same writers collide again in
		// lockstep until the tries run out (#527); a random, growing
		// wait spreads them.
		if try < busyTries-1 && !busyWait(ctx, try) {
			break
		}
	}
	// A lost write race means the caller's read is stale, as with a
	// revision mismatch, and retrying is safe.
	if s.isBusy(err) {
		return fmt.Errorf("%w: %w", domain.ErrConflict, err)
	}
	return err
}

// busyWait sleeps a random time up to 1ms<<try (capped at 64ms). It
// reports false if ctx ends first.
func busyWait(ctx context.Context, try int) bool {
	d := time.Duration(rand.Int64N(int64(time.Millisecond << min(try, 6))))
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (s *Store) isBusy(err error) bool {
	return s.busyRetry && err != nil && isBusy(err)
}

func (s *Store) txOnce(ctx context.Context, fn func(tx *sql.Tx) error) error {
	h := s.wlog.begin(ctx)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	h.acquired()
	// Runs after the rollback below, so the hold covers the whole use.
	defer h.release()
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if s.commit != nil {
		s.commit()
	}
	return nil
}
