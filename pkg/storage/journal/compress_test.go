package journal_test

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// TestMaybe: a due sweep compresses only sessions closed before the
// cutoff, a second call inside the hour does nothing, and an empty After
// is off.
func TestMaybe(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.Date(2026, 11, 8, 8, 0, 0, 0, time.UTC)
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "c.db"), sqlite.Options{Now: func() time.Time { return now }})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	root := t.TempDir()
	sessionDir := func(id string) string { return filepath.Join(root, id) }
	plain := func(id string) string { return filepath.Join(sessionDir(id), host.JournalFile) }
	add := func(closed bool) string {
		t.Helper()
		created, err := st.Apply(ctx, "test", store.Graph{Tickets: []store.NewTicket{{Project: "js", Kind: domain.KindSession, Fields: json.RawMessage(`{"agent":"fake"}`)}}})
		require.NoError(t, err)
		tk := created[0]
		if closed {
			_, err = st.Release(ctx, "test", tk.ID, nil, store.Outcome{Close: "done"})
			require.NoError(t, err)
		}
		dir := sessionDir(tk.ID)
		require.NoError(t, os.MkdirAll(dir, 0o700))
		var b strings.Builder
		for i := 1; i <= 5; i++ {
			fmt.Fprintf(&b, `{"seq":%d,"t":%d,"from":"agent","msg":{"jsonrpc":"2.0","method":"session/update","params":{}}}`+"\n", i, 1000+i)
		}
		testutil.WriteText(t, filepath.Join(dir, host.JournalFile), b.String())
		return tk.ID
	}

	old := add(true)
	now = now.Add(24 * time.Hour)
	newer := add(true)
	open := add(false)
	now = now.Add(23*time.Hour + 45*time.Minute)

	sw := &journal.Sweeper{Store: st, SessionDir: sessionDir, Log: slog.New(slog.DiscardHandler)}
	var wg sync.WaitGroup

	sw.Maybe(ctx, now, config.JournalCompress{}, wg.Go)
	wg.Wait()
	assert.True(t, sw.LastSweep().IsZero(), "off")
	assert.FileExists(t, plain(old))

	cfg := config.JournalCompress{After: "24h", Level: 3}
	sw.Maybe(ctx, now, cfg, wg.Go)
	wg.Wait()
	assert.False(t, sw.Running())
	assert.Equal(t, now, sw.LastSweep())
	assert.NoFileExists(t, plain(old))
	assert.FileExists(t, filepath.Join(sessionDir(old), host.CompressedJournalFile))
	assert.FileExists(t, plain(newer), "closed less than after ago")
	assert.FileExists(t, plain(open), "still open")

	// Inside the hour: no second sweep, even though newer is now due.
	now = now.Add(30 * time.Minute)
	sw.Maybe(ctx, now, cfg, wg.Go)
	wg.Wait()
	assert.FileExists(t, plain(newer))

	now = now.Add(journal.CompressEvery)
	sw.Maybe(ctx, now, cfg, wg.Go)
	wg.Wait()
	assert.NoFileExists(t, plain(newer))
}
