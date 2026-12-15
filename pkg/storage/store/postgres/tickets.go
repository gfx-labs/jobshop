package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	sqldb "github.com/gfx-labs/jobshop/pkg/storage/store/postgres/pgdb"
)

// Store is the Postgres ticket store (JOB-41). It owns its
// transactions: writes run serializable, set per transaction, and are
// rerun on a serialization failure or deadlock. Reads outside a
// transaction run on a separate read-only pool at the server default
// (read committed), so Desk reads neither fail with 40001 nor compete
// with claims for connections. Claims lock their candidate with
// FOR UPDATE SKIP LOCKED, so concurrent claimers take different rows
// instead of colliding on one and retrying.
type Store struct {
	*ticketstore.Core
	db *sql.DB
	q  *sqldb.Queries
	// rdb and rq serve reads outside a transaction.
	rdb    *sql.DB
	rq     *sqldb.Queries
	reg    *registry
	commit func()
	// retries counts transactions rerun after a lost race, for the
	// claim benchmark.
	retries atomic.Int64
}

var _ store.Store = (*Store)(nil)

// newStore returns a store over the write pool db and the read pool rdb.
// Close closes both.
func newStore(db, rdb *sql.DB, opt Options) (*Store, error) {
	s := &Store{
		db: db, q: sqldb.New(db), rdb: rdb, rq: sqldb.New(rdb), reg: &registry{},
		commit: opt.OnCommit,
	}
	var err error
	s.Core, err = ticketstore.New(db, ticketstore.Backend{
		Reader: s.rq, Write: s.sqlTx, Candidate: s.claimCandidate, Each: s.each,
		Bind: func(tx *sql.Tx) ticketstore.Queries { return sqldb.New(tx) }, Constraint: classify,
	}, opt.Now, opt.Prefix, opt.IDs)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Close closes the database.
func (s *Store) Close() error {
	_ = s.rdb.Close()
	return s.db.Close()
}

// Retries is how many write transactions were rerun after losing a
// race since Open.
func (s *Store) Retries() int64 { return s.retries.Load() }

// busyTries bounds how often tx reruns a transaction that lost a write
// race (a serialization failure or deadlock).
const busyTries = 16

// serializable is the isolation of every write transaction. Serializable:
// the claim and sweep guards (#406) read other rows in the same
// statement as the write; under read committed a concurrent writer could
// pass them on a stale snapshot.
var serializable = &sql.TxOptions{Isolation: sql.LevelSerializable}

// sqlTx runs fn in a write transaction, rerunning it when it loses a
// write race. Collections (#579) use it with plain SQL.
func (s *Store) sqlTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	var err error
	for try := range busyTries {
		if err = s.txOnce(ctx, fn); !isBusy(err) {
			break
		}
		s.retries.Add(1)
		// Rerunning at once lets the same writers collide again in
		// lockstep until the tries run out (#527); a random, growing
		// wait spreads them.
		if try < busyTries-1 && !busyWait(ctx, try) {
			break
		}
	}
	// A lost write race means the caller's read is stale, as with a
	// revision mismatch, and retrying is safe.
	if isBusy(err) {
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

func (s *Store) txOnce(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, serializable)
	if err != nil {
		return err
	}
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
