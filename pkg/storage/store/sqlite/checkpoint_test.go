package sqlite_test

import (
	"database/sql"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

const (
	testWALLimit = 256 << 10
	testRowBytes = 64 << 10
)

func insertBlob(t *testing.T, s *sqlite.Store, step string) {
	t.Helper()
	ctx := store.WithStep(t.Context(), step)
	require.NoError(t, s.WriteTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", testRowBytes)
		return err
	}))
}

func newBlobStore(t *testing.T) *sqlite.Store {
	t.Helper()
	s := openTest(t, sqlite.Options{WALCheckpointBytes: testWALLimit})
	t.Cleanup(func() { _ = s.Close() })
	require.NoError(t, s.WriteTx(t.Context(), func(tx *sql.Tx) error {
		_, err := tx.ExecContext(t.Context(), "CREATE TABLE blob_t (b BLOB)")
		return err
	}))
	return s
}

// TestBackgroundCheckpoint (#1517): writes past the WAL limit are
// checkpointed by the background loop, and no commit runs the checkpoint
// itself, so none holds the writer for it.
func TestBackgroundCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	before := sqlite.CheckpointRuns(s)
	for range 2 * testWALLimit / testRowBytes {
		insertBlob(t, s, "burst")
	}
	// A commit past the limit wakes the loop; no wall time is involved.
	require.NoError(t, sqlite.WaitCheckpoint(ctx, s, before))
	for _, c := range s.WriterCalls() {
		assert.False(t, c.Checkpoint, "%s checkpointed inside COMMIT", c.Label())
	}
}

// TestWALBoundedUnderBurst (#1517): many times the limit is written; after
// each commit past it the test waits for the checkpoint, which lets SQLite
// restart the WAL, so the file never holds more than the limit plus one
// transaction.
func TestWALBoundedUnderBurst(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	var peak int64
	for range 20 * testWALLimit / testRowBytes {
		runs := sqlite.CheckpointRuns(s)
		insertBlob(t, s, "burst")
		size := sqlite.WALSize(s)
		peak = max(peak, size)
		if size >= testWALLimit {
			require.NoError(t, sqlite.WaitCheckpoint(ctx, s, runs))
		}
	}
	assert.Positive(t, sqlite.CheckpointRuns(s))
	assert.Less(t, peak, int64(2*testWALLimit), "WAL grew past the limit")
	for _, c := range s.WriterCalls() {
		assert.False(t, c.Checkpoint, "%s checkpointed inside COMMIT", c.Label())
	}
}

// TestWALTruncatedPastHardLimit (#1517): a WAL far past the limit is
// truncated, not only copied, so the file does not keep its size.
func TestWALTruncatedPastHardLimit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	runs := sqlite.CheckpointRuns(s)
	require.NoError(t, s.WriteTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", 20*testWALLimit)
		return err
	}))
	require.Greater(t, sqlite.WALSize(s), int64(16*testWALLimit))
	require.NoError(t, sqlite.WaitCheckpoint(ctx, s, runs))
	assert.Zero(t, sqlite.WALSize(s))
}

// TestCheckpointDefersToCommit (#1520): a checkpoint that would start while
// a COMMIT is in flight does not run, since both fsync; it runs once the
// commit has ended. Driven by explicit calls, no wall time.
func TestCheckpointDefersToCommit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	insertBlob(t, s, "burst") // below the limit: the loop is not running
	runs := sqlite.CheckpointRuns(s)

	release := sqlite.HoldCommit(s)
	assert.Equal(t, int64(1), sqlite.RunCheckpoint(ctx, s), "deferred")
	assert.Equal(t, runs, sqlite.CheckpointRuns(s), "no checkpoint under a commit")

	release()
	assert.Equal(t, int64(1), sqlite.RunCheckpoint(ctx, s))
	assert.Equal(t, runs+1, sqlite.CheckpointRuns(s), "runs once the commit ended")
}

// TestWriterCallMarksBackgroundCheckpoint (#1520): a commit that overlaps
// the background checkpoint says so in the writer log, and is not counted
// as a checkpoint inside COMMIT; a commit that does not overlap says
// neither.
func TestWriterCallMarksBackgroundCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	var offset atomic.Int64
	base := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	sqlite.SetWriterClock(s, func() time.Time { return base.Add(time.Duration(offset.Load())) })
	slow := func(step string) {
		require.NoError(t, s.WriteTx(store.WithStep(ctx, step), func(tx *sql.Tx) error {
			offset.Add(int64(time.Second)) // a hold over the log's floor
			_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", testRowBytes)
			return err
		}))
	}

	slow("plain")
	end := sqlite.CheckpointRunning(s)
	slow("overlap")
	end()

	byStep := map[string]sqlite.WriterCall{}
	for _, c := range s.WriterCalls() {
		byStep[c.Step] = c
	}
	require.Contains(t, byStep, "plain")
	require.Contains(t, byStep, "overlap")
	assert.False(t, byStep["plain"].BGCheckpoint)
	assert.True(t, byStep["overlap"].BGCheckpoint)
	assert.False(t, byStep["overlap"].Checkpoint, "not a checkpoint inside COMMIT")
}

// TestWriterCallMarksWALRestart (#1526): the commit that starts the WAL
// over after a checkpoint, and trims the file to journal_size_limit, says
// so in the writer log; an ordinary commit says neither.
func TestWriterCallMarksWALRestart(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	var offset atomic.Int64
	base := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	sqlite.SetWriterClock(s, func() time.Time { return base.Add(time.Duration(offset.Load())) })
	slow := func(step string) {
		require.NoError(t, s.WriteTx(store.WithStep(ctx, step), func(tx *sql.Tx) error {
			offset.Add(int64(time.Second)) // a hold over the log's floor
			_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", testRowBytes)
			return err
		}))
	}

	// Grow the WAL past the limit and let the checkpoint finish it, so the
	// next commit restarts it.
	runs := sqlite.CheckpointRuns(s)
	for range 2 * testWALLimit / testRowBytes {
		insertBlob(t, s, "grow")
	}
	require.NoError(t, sqlite.WaitCheckpoint(ctx, s, runs))
	// The run that ended the wait may have started before the last inserts,
	// leaving frames behind it, and a WAL that is not fully copied is not
	// restarted (#1537). Copy the rest here, with no commit in flight.
	sqlite.RunCheckpoint(ctx, s)
	slow("restart")
	slow("plain")

	byStep := map[string]sqlite.WriterCall{}
	for _, c := range s.WriterCalls() {
		byStep[c.Step] = c
	}
	require.Contains(t, byStep, "restart")
	require.Contains(t, byStep, "plain")
	r, p := byStep["restart"], byStep["plain"]
	assert.True(t, r.WALRestart, "the commit after a finished checkpoint restarts the WAL")
	assert.True(t, r.WALTruncated, "journal_size_limit trims the file in that commit")
	assert.Greater(t, r.WALBefore, r.WALAfter)
	assert.False(t, p.WALRestart)
	assert.False(t, p.WALTruncated)
	assert.Greater(t, p.WALAfter, p.WALBefore)
}

// TestWriterCallTimesWALSync (#1532): a commit at or over the floor gets an
// fsync probe of the WAL and reports the bytes it wrote; one under it gets
// no probe.
func TestWriterCallTimesWALSync(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := newBlobStore(t)
	var offset atomic.Int64
	base := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	sqlite.SetWriterClock(s, func() time.Time { return base.Add(time.Duration(offset.Load())) })
	var probed []string
	sqlite.SetWALSync(s, 0, func(path string) time.Duration {
		probed = append(probed, path)
		offset.Add(int64(time.Second)) // after the writer is released
		return 400 * time.Millisecond
	})
	require.NoError(t, s.WriteTx(store.WithStep(ctx, "probe"), func(tx *sql.Tx) error {
		offset.Add(int64(time.Second))
		_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", testRowBytes)
		return err
	}))
	require.Len(t, probed, 1)
	assert.True(t, strings.HasSuffix(probed[0], "-wal"))

	var got sqlite.WriterCall
	for _, c := range s.WriterCalls() {
		if c.Step == "probe" {
			got = c
		}
	}
	assert.Equal(t, 400*time.Millisecond, got.CommitSync)
	assert.GreaterOrEqual(t, got.CommitBytes, int64(testRowBytes))
	assert.Equal(t, time.Second, got.Hold, "the probe runs after the writer is released")

	sqlite.SetWALSync(s, time.Hour, func(string) time.Duration {
		t.Error("probe ran for a fast commit")
		return 0
	})
	require.NoError(t, s.WriteTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO blob_t VALUES (zeroblob(?))", testRowBytes)
		return err
	}))
}
