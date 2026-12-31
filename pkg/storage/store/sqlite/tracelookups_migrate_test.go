package sqlite_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// TestTraceLookupsMigrate: 00031 (JOB-240) adds the numbers of
// meta.github.pr and issue to ticket_meta, and leaves strings and other
// numbers alone.
func TestTraceLookupsMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := migrationPath(t)

	db := openVersion(t, path, 30)
	_, err := db.ExecContext(ctx, `INSERT INTO tickets (id, project, kind, meta, created_at, updated_at) VALUES
		('p-pr', 'p', 'task', '{"github":{"repo":"a/b","pr":42}}', 1, 1),
		('p-issue', 'p', 'task', '{"github":{"repo":"a/b","issue":7,"other":9}}', 2, 2),
		('p-text', 'p', 'task', '{"github":{"repo":"a/b","issue":"7"}}', 3, 3),
		('p-none', 'p', 'task', '{}', 4, 4)`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO ticket_meta (ticket_id, pack, mkey, value, created_at) VALUES
		('p-pr', 'github', 'repo', 'a/b', 1), ('p-issue', 'github', 'repo', 'a/b', 2),
		('p-text', 'github', 'repo', 'a/b', 3), ('p-text', 'github', 'issue', '7', 3)`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	s := openAt(t, path, sqlite.Options{})
	defer func() { _ = s.Close() }()
	for _, c := range []struct{ key, value, want string }{
		{"pr", "42", "p-pr"}, {"issue", "7", "p-issue p-text"}, {"other", "9", ""},
	} {
		got, err := s.List(ctx, store.Filter{MetaPack: "github", MetaKey: c.key, MetaValue: c.value, Order: store.OrderOldest})
		require.NoError(t, err)
		var ids []string
		for _, tk := range got {
			ids = append(ids, tk.ID)
		}
		want := []string(nil)
		if c.want != "" {
			want = strings.Fields(c.want)
		}
		assert.Equal(t, want, ids, c.key)
	}
}
