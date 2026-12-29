package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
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
	// WALCheckpointBytes is the WAL size past which a background
	// checkpoint runs off the writer connection (#1517). 0 is 4 MiB,
	// SQLite's own automatic checkpoint size; negative leaves SQLite's
	// automatic checkpoint on the writer. In-memory databases always do.
	WALCheckpointBytes int64
	// Log receives background checkpoint failures. Default: discarded.
	Log *slog.Logger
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
	// rdb serves reads outside a transaction.
	rdb *sql.DB
	// wc and rc are the statement caches of db and rdb (#433).
	wc, rc *stmtCache
	// busyRetry reruns a transaction on SQLITE_BUSY (Concurrent only).
	busyRetry bool
	commit    func()
	// dbPath is the database file, for noticing a checkpoint in COMMIT
	// (#1489); empty for a database with no file of its own.
	dbPath string
	// cp and cdb run WAL checkpoints off the writer (#1517); nil when
	// SQLite checkpoints on the writer.
	cp  *checkpointer
	cdb *sql.DB
	// wlog records who queues for and holds the writer (#1273).
	wlog writerLog
	// syncFloor is the COMMIT time from which the writer log times an fsync
	// of the WAL (#1532); syncWAL does it. Both are replaced in tests.
	syncFloor time.Duration
	syncWAL   func(walPath string) time.Duration
	// sampler samples a slow COMMIT's goroutine stack (#1535).
	sampler commitSampler
}

var _ store.Store = (*Store)(nil)

// SQLite-specific dialect queries: json_each avoids variable-length IN
// statements (#1366), and ticket_meta carries created_at for
// ticket_meta_newest (#1314).
const sqliteLabelsForSQL = `-- name: LabelsFor :many
SELECT ticket_id, label FROM labels
WHERE ticket_id IN (SELECT value FROM json_each($1))
ORDER BY ticket_id, label
`

const sqliteAddTicketMetaSQL = `-- name: AddTicketMeta :exec
INSERT INTO ticket_meta (ticket_id, pack, mkey, value, created_at)
SELECT $1, $2, $3, $4, t.created_at FROM tickets t WHERE t.id = $1
`

func sqliteLabelsArg(ids []string) (any, error) {
	b, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// newStore returns a store over the writer db and the reader pool rdb
// (nil: read on db). Close closes both.
func newStore(db, rdb *sql.DB, opt Options) (*Store, error) {
	s := &Store{
		db: db, wc: newStmtCache(db), busyRetry: opt.Concurrent,
		commit: opt.OnCommit, syncFloor: commitSyncFloor, syncWAL: syncFile, sampler: newCommitSampler(),
	}
	s.rdb, s.rc = db, s.wc
	if rdb != nil {
		s.rdb, s.rc = rdb, newStmtCache(rdb)
		s.rc.reads = &readCounts{}
	}
	var err error
	s.Core, err = ticketstore.New(db, ticketstore.Backend{
		Reader:         s.rc.conn(s.rdb),
		Bind:           func(tx *sql.Tx) ticketstore.DBTX { return s.wc.conn(tx) },
		Write:          s.sqlTx,
		Render:         func(q *bqb.Query) (string, []any, error) { return q.ToSql() },
		ListQuery:      listQuery,
		CandidateQuery: candidateQuery,
		EndedExpr:      "json_extract(fields, '$.ended') IS NOT NULL",
		RecallSQL:      recallSQL,
		RecallMatch:    recallMatch,
		RecallRead: func(ctx context.Context, fn func(ticketstore.DBTX) error) error {
			return s.readRetry(ctx, s.rc.conn(s.rdb), fn)
		},
		Maintain:         s.maintain,
		Constraint:       classifyErr,
		LabelsForSQL:     sqliteLabelsForSQL,
		LabelsArg:        sqliteLabelsArg,
		AddTicketMetaSQL: sqliteAddTicketMetaSQL,
		Collections:      s.collectionDialect(),
		PrecheckLeases:   true,
	}, opt.Now, opt.Prefix, opt.IDs)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// DB is the store's write database. storemigrate copies into it.
func (s *Store) DB() *sql.DB { return s.db }

// WriteTx runs fn in a write transaction, as the ticket writes do.
func (s *Store) WriteTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return s.sqlTx(ctx, fn)
}

// Close closes the database.
func (s *Store) Close() error {
	if s.cp != nil {
		s.cp.stop()
		_ = s.cdb.Close()
	}
	if s.rdb != s.db {
		_ = s.rdb.Close()
	}
	return s.db.Close()
}

// schemaTries bounds how often a read repeats after SQLITE_SCHEMA. The
// error lasts while the writer applies a registration's DDL, so each try
// waits a little longer (BusyWait) instead of spinning.
const schemaTries = 16

func (s *Store) readRetry(ctx context.Context, db ticketstore.DBTX, fn func(ticketstore.DBTX) error) error {
	var err error
	for try := range schemaTries {
		if err = fn(db); !isSchema(err) {
			break
		}
		if try < schemaTries-1 && !ticketstore.BusyWait(ctx, try) {
			break
		}
	}
	return err
}

// sqlTx runs fn in a write transaction, rerunning it when it loses a
// write race. Collections (#579) use it with plain SQL.
func (s *Store) sqlTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return ticketstore.RetryTx(ctx, s.isBusy, nil, func() error {
		return s.txOnce(ctx, fn)
	})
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
	// Runs last: after the rollback and the sync probe below. The hold ends
	// at the rollback, which returns the writer to the pool.
	defer h.release()
	defer h.syncProbe(s.syncWAL, s.dbPath)
	defer func() {
		_ = tx.Rollback()
		h.ended()
	}()
	if err := fn(tx); err != nil {
		return err
	}
	before, start := stampDB(s.dbPath), h.log.now()
	walBefore := readWAL(s.dbPath)
	var gen int64
	if s.cp != nil {
		gen = s.cp.gen.Load()
	}
	if s.cp != nil {
		s.cp.commits.Add(1)
	}
	stopWatch := h.watchCommit(s.sampler)
	err = tx.Commit()
	stopWatch()
	if s.cp != nil {
		s.cp.commits.Add(-1)
	}
	// A file change while the background checkpoint ran is its work, not
	// this commit's.
	ckpt := s.dbPath != "" && stampDB(s.dbPath) != before
	bg := s.cp != nil && overlapped(gen, s.cp.gen.Load())
	if bg {
		ckpt = false
	}
	h.committed(start, s.syncFloor, ckpt, bg, walBefore, readWAL(s.dbPath))
	if err != nil {
		return err
	}
	if s.cp != nil {
		s.cp.notify(s.cdb)
	}
	if s.commit != nil {
		s.commit()
	}
	return nil
}
