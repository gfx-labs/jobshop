package sqlite

import (
	"context"
	"database/sql"
	"io/fs"
	"time"

	"github.com/pressly/goose/v3"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
)

// ListSQL returns the List statement of spec on s, for plan tests.
func ListSQL(ctx context.Context, s *Store, spec store.CollectionSpec, f store.RecordFilter) (string, []any, error) {
	col, err := s.Collection(ctx, spec)
	if err != nil {
		return "", nil, err
	}
	return ticketstore.CollectionListSQL(col, f)
}

// CountSQL returns the Count statement of spec on s, for plan tests.
func CountSQL(ctx context.Context, s *Store, spec store.CollectionSpec, f store.RecordFilter) (string, []any, error) {
	col, err := s.Collection(ctx, spec)
	if err != nil {
		return "", nil, err
	}
	return ticketstore.CollectionCountSQL(col, f)
}

// RegisterDDL is registerDDL, for tests.
var RegisterDDL = registerDDL

// QuoteLit is ticketstore.QuoteLit, for tests.
var QuoteLit = ticketstore.QuoteLit

// MigrateDownTo rolls db back to version with the migrations' Down
// sections, for migration tests.
func MigrateDownTo(ctx context.Context, db *sql.DB, version int64) error {
	p, err := goose.NewProvider(goose.DialectSQLite3, db, mustSub(migrations, "migrations"))
	if err != nil {
		return err
	}
	_, err = p.DownTo(ctx, version)
	return err
}

// ClaimSQL returns the candidate statements Claim runs for f, one per
// state, for plan tests.
func ClaimSQL(ctx context.Context, s *Store, spec store.CollectionSpec, f store.RecordFilter) ([]string, [][]any, error) {
	col, err := s.Collection(ctx, spec)
	if err != nil {
		return nil, nil, err
	}
	return ticketstore.CollectionClaimSQL(col, f, s.Now())
}

// ClaimNextSQL returns the ClaimNext candidate statement, for plan tests.
func ClaimNextSQL(s *Store, req store.ClaimNext) (string, []any, error) {
	return candidateQuery(req, ticketstore.NS(s.Now())).ToSql()
}

// TicketListSQL returns the List statement for f, for plan tests.
func TicketListSQL(s *Store, f store.Filter) (string, []any, error) {
	q, err := listQuery(f, ticketstore.NS(s.Now()))
	if err != nil {
		return "", nil, err
	}
	return q.ToSql()
}

// SetWriterClock replaces the clock of the writer log, so a test controls
// the waits and holds it records.
func SetWriterClock(s *Store, now func() time.Time) { s.wlog.nowFunc = now }

// SetWALSync replaces the WAL sync probe and the commit time from which it
// runs, so a test needs no slow disk.
func SetWALSync(s *Store, floor time.Duration, probe func(walPath string) time.Duration) {
	s.syncFloor, s.syncWAL = floor, probe
}

// ReaderCacheKiB is the page cache limit, in KiB, of a reader connection.
func ReaderCacheKiB(ctx context.Context, s *Store) (int, error) {
	var n int
	err := s.rdb.QueryRowContext(ctx, "PRAGMA cache_size").Scan(&n)
	return -n, err
}

// WALSize is the size of the write-ahead log file.
func WALSize(s *Store) int64 { return s.cp.walSize() }

// CheckpointRuns counts the background checkpoints that finished.
func CheckpointRuns(s *Store) int64 { return s.cp.runs.Load() }

// WaitCheckpoint blocks until more than after background checkpoints have
// finished.
func WaitCheckpoint(ctx context.Context, s *Store, after int64) error {
	for s.cp.runs.Load() <= after {
		select {
		case <-s.cp.ran:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// HoldCommit makes the store look as if a writer COMMIT were in flight, and
// returns the call that ends it.
func HoldCommit(s *Store) (release func()) {
	s.cp.commits.Add(1)
	return func() { s.cp.commits.Add(-1) }
}

// RunCheckpoint runs one background checkpoint on the calling goroutine and
// reports how many runs were deferred for a commit in flight so far.
func RunCheckpoint(ctx context.Context, s *Store) (deferred int64) {
	s.cp.run(ctx, s.cdb)
	return s.cp.deferred.Load()
}

// CheckpointRunning makes the store look as if the background checkpoint
// were running, and returns the call that ends it.
func CheckpointRunning(s *Store) (end func()) {
	s.cp.gen.Add(1)
	return func() { s.cp.gen.Add(1) }
}

// SetCommitSampler replaces the COMMIT stack sampler: after runs f as if d
// had passed (or never), stack returns what a dump would.
func SetCommitSampler(s *Store, after func(d time.Duration, f func()) func(), stack func() string) {
	s.sampler = commitSampler{after: after, stack: stack, every: commitSampleEvery}
}

// SetCommitProc makes the COMMIT sampler read /proc from fsys.
func SetCommitProc(s *Store, fsys fs.FS) { s.sampler.proc = procReader{fsys} }

// ParseCommitStack is parseCommitStack.
func ParseCommitStack(dump string) string { return parseCommitStack(dump) }
