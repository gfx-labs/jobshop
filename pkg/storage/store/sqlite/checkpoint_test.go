package sqlite_test

import (
	"database/sql"
	"testing"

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
