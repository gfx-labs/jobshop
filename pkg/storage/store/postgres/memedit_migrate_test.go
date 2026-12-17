package postgres_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/storage/store/postgres"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// TestMemoryEditsMigrate: 00006 (#579) copies memory_edits rows into
// the collection with their ids, Down copies them back, and Up again
// keeps them.
func TestMemoryEditsMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, db := openRaw(t)

	require.NoError(t, postgres.MigrateDownTo(ctx, db, 5))
	for _, q := range []string{
		`INSERT INTO memory_edits (id, pr, learnings, pools, merged_at, baseline, state, after, reason, evaluated_at, created_at)
		 VALUES (3, 'https://x/pull/1', '[7,8]', '["dev"]', 1000, '{"runs":4}', 'helped', '{"runs":5}', 'fewer retries', 5000, 900)`,
		`INSERT INTO memory_edits (id, learnings, pools, merged_at, created_at, path, before, existed)
		 VALUES (5, '[]', '[]', 2000, 2000, 'memory/global.md', 'old text', 1)`,
	} {
		_, err := db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	require.NoError(t, postgres.Migrate(ctx, db))
	storetest.CheckMigratedMemoryEdits(t, s)

	require.NoError(t, postgres.MigrateDownTo(ctx, db, 5))
	var n int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM memory_edits").Scan(&n))
	assert.Equal(t, 2, n)
	require.NoError(t, postgres.Migrate(ctx, db))
	storetest.CheckMigratedMemoryEdits(t, s)
	storetest.CheckMigratedMemoryEditsNext(t, s, false)
}
