package postgres

import (
	"context"
	"database/sql"
	"sync/atomic"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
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
	// rdb serves reads outside a transaction.
	rdb    *sql.DB
	commit func()
	// retries counts transactions rerun after a lost race, for the
	// claim benchmark.
	retries atomic.Int64
}

var _ store.Store = (*Store)(nil)

// Postgres-specific dialect queries: ANY($1::text[]) avoids variable-length
// IN statements and stays under Postgres's 65535 parameter limit (#1366),
// and Postgres's ticket_meta has no created_at column.
const pgLabelsForSQL = `-- name: LabelsFor :many
SELECT ticket_id, label FROM labels
WHERE ticket_id = ANY($1::text[])
ORDER BY ticket_id, label
`

const pgAddTicketMetaSQL = `-- name: AddTicketMeta :exec
INSERT INTO ticket_meta (ticket_id, pack, mkey, value) VALUES ($1, $2, $3, $4)
`

// newStore returns a store over the write pool db and the read pool rdb.
// Close closes both.
func newStore(db, rdb *sql.DB, opt Options) (*Store, error) {
	s := &Store{db: db, rdb: rdb, commit: opt.OnCommit}
	var err error
	s.Core, err = ticketstore.New(db, ticketstore.Backend{
		Reader:           s.rdb,
		Write:            s.sqlTx,
		Render:           func(q *bqb.Query) (string, []any, error) { return q.ToPgsql() },
		ListQuery:        listQuery,
		CandidateQuery:   candidateQuery,
		EndedExpr:        "CAST(fields AS jsonb)->>'ended' IS NOT NULL",
		RecallSQL:        recallSQL,
		RecallMatch:      recallMatch,
		Constraint:       classify,
		LabelsForSQL:     pgLabelsForSQL,
		AddTicketMetaSQL: pgAddTicketMetaSQL,
		Collections:      s.collectionDialect(),
	}, opt.Now, opt.Prefix, opt.IDs)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// DB is the store's write pool. storemigrate copies into it.
func (s *Store) DB() *sql.DB { return s.db }

// Close closes the database.
func (s *Store) Close() error {
	_ = s.rdb.Close()
	return s.db.Close()
}

// Retries is how many write transactions were rerun after losing a
// race since Open.
func (s *Store) Retries() int64 { return s.retries.Load() }

// serializable is the isolation of every write transaction. Serializable:
// the claim and sweep guards (#406) read other rows in the same
// statement as the write; under read committed a concurrent writer could
// pass them on a stale snapshot.
var serializable = &sql.TxOptions{Isolation: sql.LevelSerializable}

// sqlTx runs fn in a write transaction, rerunning it when it loses a
// write race. Collections (#579) use it with plain SQL.
func (s *Store) sqlTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return ticketstore.RetryTx(ctx, isBusy, func() { s.retries.Add(1) }, func() error {
		return s.txOnce(ctx, fn)
	})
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
