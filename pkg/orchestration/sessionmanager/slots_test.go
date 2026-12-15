package sessionmanager_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func TestTicketPromptComments(t *testing.T) {
	t.Parallel()
	tk := domain.Ticket{ID: "js-1", Title: "Resolve #70", Body: "the body"}
	plain := sessionmanager.TicketPromptText("pool prompt", tk, nil)
	assert.NotContains(t, plain, "# Recent comments")
	assert.Equal(t, plain, sessionmanager.TicketPromptText("pool prompt", tk, []domain.Comment{}))

	at := time.Date(2026, 11, 1, 20, 0, 0, 0, time.UTC)
	var cs []domain.Comment
	for i, b := range []string{"first", "second", "third", "fourth", strings.Repeat("x", 3000)} {
		cs = append(cs, domain.Comment{Author: "js-s", Body: b, CreatedAt: at.Add(time.Duration(i) * time.Minute)})
	}
	p := sessionmanager.TicketPromptText("pool prompt", tk, cs)
	head, _, ok := strings.Cut(plain, "The jobshop CLI")
	assert.True(t, ok)
	assert.True(t, strings.HasPrefix(p, head), "body before comments")
	assert.Contains(t, p, "# Recent comments")
	assert.NotContains(t, p, "first", "only the last 3")
	assert.NotContains(t, p, "second")
	assert.Contains(t, p, "[2026-11-01T20:02:00Z] js-s:\nthird")
	assert.Contains(t, p, strings.Repeat("x", 2000)+" [truncated]")
	assert.NotContains(t, p, strings.Repeat("x", 2001))
	assert.Contains(t, p, "refinery finding")
	assert.Less(t, strings.Index(p, "# Recent comments"), strings.Index(p, "The jobshop CLI"))
}

func newSlotManager(t *testing.T) (*sessionmanager.Manager, store.Store, *config.Config) {
	t.Helper()
	dir := t.TempDir()
	st, _ := sqlitetest.OpenDir(t, dir)
	cfg := &config.Config{
		Projects: map[string]config.Project{"js": {}},
		Agents:   map[string]config.Agent{"fake": {Command: "/bin/false"}},
		Pools: map[string]config.Pool{
			"dev": {
				Agent: "fake", Dir: dir,
				Isolation: &config.Isolation{User: &config.IsolationUser{
					UID: 1000, MapUID: 100000, MapGID: 100000, Groups: []string{"100"},
					PerSession: &config.PerSession{Range: 2},
				}},
			},
			"plain": {Agent: "fake", Dir: dir},
		},
	}
	return managerWith(dir, st, cfg), st, cfg
}

func managerWith(dir string, st store.Store, cfg *config.Config) *sessionmanager.Manager {
	return &sessionmanager.Manager{
		Super:       sessionmanager.NewSupervisor(),
		Store:       sessionmanager.BindStore(st),
		Root:        config.Root{Dir: dir},
		Config:      func() *config.Config { return cfg },
		Log:         testutil.DiscardLog(),
		Tracer:      noop.NewTracerProvider().Tracer("test"),
		OpenSession: func(domain.Ticket) error { return nil },
	}
}

func slotOf(t *testing.T, tk domain.Ticket) int {
	t.Helper()
	f, err := domain.DecodeFields[domain.SessionFields](tk)
	require.NoError(t, err)
	require.NotNil(t, f.Slot)
	return *f.Slot
}

func TestSlotAllocationAndRestart(t *testing.T) {
	t.Parallel()
	m, st, cfg := newSlotManager(t)
	ctx := t.Context()

	assert.Equal(t, 2, m.SlotCapacity(ctx, cfg, "dev"))
	assert.Equal(t, -1, m.SlotCapacity(ctx, cfg, "plain"), "no per_session: no limit")
	plain, err := m.NewSession(ctx, cfg, "test", "js", "plain", "external", "", "s", "", "")
	require.NoError(t, err)
	pf, err := domain.DecodeFields[domain.SessionFields](plain)
	require.NoError(t, err)
	assert.Nil(t, pf.Slot)

	a, err := m.NewSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	assert.Equal(t, 0, slotOf(t, a))

	// A new manager over the same store sees persisted slot 0 and allocates slot 1.
	m2 := managerWith(m.Root.Dir, st, cfg)
	b, err := m2.NewSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	assert.Equal(t, 1, slotOf(t, b))
	assert.Equal(t, 0, m2.SlotCapacity(ctx, cfg, "dev"))

	_, err = m2.NewSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.ErrorIs(t, err, sessionmanager.ErrSlotsFull)

	// Ending slot 0 frees the lowest slot for reuse.
	storetest.Close(t, st, a.ID, "done")
	assert.Equal(t, 1, m2.SlotCapacity(ctx, cfg, "dev"))
	d, err := m2.NewSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	assert.Equal(t, 0, slotOf(t, d))
}

func TestRemoveSlotHome(t *testing.T) {
	t.Parallel()
	m, st, cfg := newSlotManager(t)
	ctx := t.Context()
	a, err := m.NewSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	b, err := m.NewSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	ha, hb := m.MappedHomeDir("dev", new(slotOf(t, a))), m.MappedHomeDir("dev", new(slotOf(t, b)))
	for _, h := range []string{ha, hb} {
		require.NoError(t, os.MkdirAll(filepath.Join(h, ".cache"), 0o700))
		testutil.WriteText(t, filepath.Join(h, ".cache", "f"), "x")
	}

	m.RemoveSlotHome(cfg, a)
	assert.DirExists(t, ha, "open session keeps its home")

	closed := storetest.Close(t, st, a.ID, "done")
	m.RemoveSlotHome(cfg, closed)
	assert.NoDirExists(t, ha)
	assert.DirExists(t, hb)
}
