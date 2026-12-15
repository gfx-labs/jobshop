package sqlite_test

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// migrationPath starts with a database opened and closed by the current store.
func migrationPath(t *testing.T) string {
	t.Helper()
	path := testPath(t)
	s := openAt(t, path, sqlite.Options{})
	require.NoError(t, s.Close())
	return path
}

// openVersion runs the Down migrations. Close the raw connection before
// reopening the store to exercise the normal upgrade path.
func openVersion(t *testing.T, path string, version int64) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.NoError(t, sqlite.MigrateDownTo(t.Context(), db, version))
	return db
}

// Older migrations need manual rollback statements starting at 00021.
func seedAt21(t *testing.T, path string, statements ...string) {
	t.Helper()
	db := openVersion(t, path, 21)
	for _, q := range statements {
		_, err := db.ExecContext(t.Context(), q)
		require.NoError(t, err, q)
	}
	require.NoError(t, db.Close())
}

// Table definitions shared by tests that restore the pre-collection schema.
const (
	legacyMemoryEdits = `CREATE TABLE memory_edits (
		id INTEGER PRIMARY KEY,
		pr TEXT NOT NULL DEFAULT '',
		learnings TEXT NOT NULL DEFAULT '[]',
		pools TEXT NOT NULL DEFAULT '[]',
		merged_at INTEGER NOT NULL,
		baseline TEXT NOT NULL DEFAULT '{}',
		state TEXT NOT NULL DEFAULT 'pending',
		after TEXT NOT NULL DEFAULT '{}',
		reason TEXT NOT NULL DEFAULT '',
		evaluated_at INTEGER NOT NULL DEFAULT 0,
		created_at INTEGER NOT NULL,
		path TEXT NOT NULL DEFAULT '',
		before TEXT NOT NULL DEFAULT '',
		existed INTEGER NOT NULL DEFAULT 0
	)`
	legacyWriteKeys = `CREATE TABLE write_keys (
		key TEXT PRIMARY KEY,
		op TEXT NOT NULL,
		result TEXT NOT NULL DEFAULT '',
		done INTEGER NOT NULL DEFAULT 0,
		actor TEXT NOT NULL DEFAULT '',
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL
	)`
	legacyPollCursors = `CREATE TABLE poll_cursors (
		poller TEXT NOT NULL,
		repo TEXT NOT NULL,
		stream TEXT NOT NULL,
		since INTEGER NOT NULL DEFAULT 0,
		etag TEXT NOT NULL DEFAULT '',
		updated_at INTEGER NOT NULL,
		PRIMARY KEY (poller, repo, stream)
	)`
)
