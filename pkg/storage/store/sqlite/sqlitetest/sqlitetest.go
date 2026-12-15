// Package sqlitetest opens isolated SQLite ticket stores with a fake clock for tests.
package sqlitetest

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

// DefaultTime is the fixed UTC timestamp used by Open and OpenDir.
var DefaultTime = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

// Open creates a temporary SQLite store backed by a fake clock and closes it on cleanup.
func Open(t testing.TB) (store.Store, *clock.Fake) {
	t.Helper()
	return OpenDir(t, t.TempDir())
}

// OpenDir opens jobshop.db inside dir with a fake clock and closes it on cleanup.
func OpenDir(t testing.TB, dir string) (store.Store, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(DefaultTime)
	st, err := sqlite.Open(t.Context(), filepath.Join(dir, "jobshop.db"), sqlite.Options{Now: clk.Now})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	return st, clk
}
