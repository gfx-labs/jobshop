package sqlite_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// TestMemoryEditsMigrate: rows in the old memory_edits table are in the
// memory_edits collection after 00021 (#579), with their ids, and new
// edits continue the ids.
func TestMemoryEditsMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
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

	all, err := knowledge.ListEdits(ctx, s, "", 0)
	require.NoError(t, err)
	require.Len(t, all, 2)
	w, e := all[0], all[1]
	assert.Equal(t, int64(3), e.ID)
	assert.Equal(t, "https://x/pull/1", e.PR)
	assert.Equal(t, []int64{7, 8}, e.Learnings)
	assert.Equal(t, []string{"dev"}, e.Pools)
	assert.Equal(t, time.UnixMilli(1000).UTC(), e.MergedAt)
	assert.Equal(t, 4, e.Baseline.Runs)
	assert.Equal(t, 5, e.After.Runs)
	assert.Equal(t, domain.EditHelped, e.State)
	assert.Equal(t, "fewer retries", e.Reason)
	assert.Equal(t, time.UnixMilli(5000).UTC(), e.EvaluatedAt)
	assert.Equal(t, time.UnixMilli(900).UTC(), e.CreatedAt)

	assert.Equal(t, int64(5), w.ID)
	assert.Equal(t, "memory/global.md", w.Path)
	assert.Equal(t, "old text", w.Before)
	assert.True(t, w.Existed)
	assert.Equal(t, domain.EditPending, w.State)

	// The PR stays unique and ids continue past the migrated ones.
	again, err := knowledge.AddPREdit(ctx, s, domain.MemoryEdit{PR: "https://x/pull/1", MergedAt: time.UnixMilli(3000)})
	require.NoError(t, err)
	assert.Equal(t, int64(3), again.ID)
	n, err := knowledge.AddWriteEdit(ctx, s, domain.MemoryEdit{Path: "memory/global.md", MergedAt: time.UnixMilli(3000)})
	require.NoError(t, err)
	assert.Equal(t, int64(6), n.ID)
}
