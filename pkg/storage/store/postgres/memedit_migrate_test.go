package postgres_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/storage/store/postgres"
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
	check := func() {
		t.Helper()
		all, err := knowledge.ListEdits(ctx, s, "", 0)
		require.NoError(t, err)
		require.Len(t, all, 2)
		w, e := all[0], all[1]
		assert.Equal(t, int64(3), e.ID)
		assert.Equal(t, "https://x/pull/1", e.PR)
		assert.Equal(t, []int64{7, 8}, e.Learnings)
		assert.Equal(t, 5, e.After.Runs)
		assert.Equal(t, domain.EditHelped, e.State)
		assert.Equal(t, time.UnixMilli(5000).UTC(), e.EvaluatedAt)
		assert.Equal(t, int64(5), w.ID)
		assert.True(t, w.Existed)
		assert.Equal(t, "old text", w.Before)
	}
	check()

	require.NoError(t, postgres.MigrateDownTo(ctx, db, 5))
	var n int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM memory_edits").Scan(&n))
	assert.Equal(t, 2, n)
	require.NoError(t, postgres.Migrate(ctx, db))
	check()

	again, err := knowledge.AddPREdit(ctx, s, domain.MemoryEdit{PR: "https://x/pull/1", MergedAt: time.UnixMilli(3000)})
	require.NoError(t, err)
	assert.Equal(t, int64(3), again.ID)
}
