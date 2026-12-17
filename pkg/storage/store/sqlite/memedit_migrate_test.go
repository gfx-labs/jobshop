package sqlite_test

import (
	"testing"

	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// TestMemoryEditsMigrate: rows in the old memory_edits table are in the
// memory_edits collection after 00021 (#579), with their ids, and new
// edits continue the ids.
func TestMemoryEditsMigrate(t *testing.T) {
	t.Parallel()
	path := migrationPath(t)

	seedAt21(t, path,
		"DROP INDEX ru_memory_edits_pr",
		legacyMemoryEdits,
		"DELETE FROM goose_db_version WHERE version_id = 21",
		`INSERT INTO memory_edits VALUES (3, 'https://x/pull/1', '[7,8]', '["dev"]', 1000, '{"runs":4,"steps":9}', 'helped', '{"runs":5}', 'fewer retries', 5000, 900, '', '', 0)`,
		`INSERT INTO memory_edits VALUES (5, '', '[]', '[]', 2000, '{}', 'pending', '{}', '', 0, 2000, 'memory/global.md', 'old text', 1)`,
	)

	s := openAt(t, path, sqlite.Options{})
	defer func() { _ = s.Close() }()

	storetest.CheckMigratedMemoryEdits(t, s)
	storetest.CheckMigratedMemoryEditsNext(t, s, true)
}
