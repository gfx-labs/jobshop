package sqlite_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// TestInboxMigrate: rows in the old inbox table are in the inbox
// collection after 00023 (#579) with their ids, state, lease and
// received time; new items get ids past them and dedupe against them;
// Down puts them back.
func TestInboxMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := migrationPath(t)

	seedAt21(t, path,
		`INSERT INTO inbox (id, source, delivery_id, kind, repo_or_team, number, comment_id, actor, received_at, payload, admitted, state, hook_results, holder, lease_until, attempts, updated_at, endpoint, natural_key)
		 VALUES (40, 'github', 'd40', 'issue_comment', 'a/b', 7, 'c1', 'x', 5000, '{"x":1}', '{"ok":true}', 'admitted', '[{"name":"h"}]', 'w', 9000, 2, 6000, 'gh-app', 'github:comment:a/b:c1:t')`,
		`INSERT INTO inbox (id, source, delivery_id, received_at, updated_at) VALUES (12, 'linear', 'd12', 8000, 8000)`,
	)

	check := func() {
		t.Helper()
		s := openAt(t, path, sqlite.Options{})
		defer func() { _ = s.Close() }()
		it := storetest.CheckMigratedInbox(t, s, "github:comment:a/b:c1:t", 41)
		assert.Equal(t, "gh-app", it.Endpoint)
		assert.Equal(t, "a/b", it.RepoOrTeam)
		assert.EqualValues(t, 7, it.Number)
		assert.Equal(t, "c1", it.CommentID)
		other, err := ingest.InboxGet(ctx, s, 12)
		require.NoError(t, err)
		assert.Nil(t, other.Admitted)
		assert.JSONEq(t, `[]`, string(other.HookResults))
		pend, err := ingest.InboxList(ctx, s, store.InboxFilter{State: domain.InboxPending})
		require.NoError(t, err)
		assert.Len(t, pend, 2)
	}
	check()

	// Down and up again: the rows survive the round trip.
	db := openVersion(t, path, 21)
	var cnt int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM inbox").Scan(&cnt))
	assert.Equal(t, 3, cnt)
	var admitted, hooks string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT admitted, hook_results FROM inbox WHERE id = 40").Scan(&admitted, &hooks))
	assert.JSONEq(t, `{"ok":true}`, admitted)
	assert.JSONEq(t, `[{"name":"h"}]`, hooks)
	var null bool
	require.NoError(t, db.QueryRowContext(ctx, "SELECT admitted IS NULL FROM inbox WHERE id = 12").Scan(&null))
	assert.True(t, null, "no admitted stays NULL")
	_, err := db.ExecContext(ctx, "DELETE FROM inbox WHERE id = 41")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	check()
}
