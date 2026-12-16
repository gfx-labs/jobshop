package journal_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

type shipEnv struct {
	t   *testing.T
	st  store.Store
	cfg *config.Config
	dir string
	now time.Time
}

func (e *shipEnv) sessionDir(id string) string { return filepath.Join(e.dir, id) }

func (e *shipEnv) addSession(pool string, shippedSeq int64) string {
	e.t.Helper()
	fields, err := json.Marshal(domain.SessionFields{Agent: "fake", ShippedSeq: shippedSeq})
	require.NoError(e.t, err)
	created, err := e.st.Apply(e.t.Context(), "test", store.Graph{Tickets: []store.NewTicket{{
		Project: "js", Pool: pool, Kind: domain.KindSession, Fields: fields,
	}}})
	require.NoError(e.t, err)
	return created[0].ID
}

func (e *shipEnv) cursor(id string) int64 {
	e.t.Helper()
	tk, err := e.st.Get(e.t.Context(), id)
	require.NoError(e.t, err)
	f, err := domain.DecodeFields[domain.SessionFields](tk)
	require.NoError(e.t, err)
	return f.ShippedSeq
}

// fakeVL is a VictoriaLogs insert endpoint that keeps rows, or fails.
type fakeVL struct {
	mu   sync.Mutex
	rows []map[string]any
	fail bool
}

func (v *fakeVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.fail {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	b, _ := io.ReadAll(r.Body)
	for line := range strings.SplitSeq(strings.TrimSpace(string(b)), "\n") {
		var row map[string]any
		if json.Unmarshal([]byte(line), &row) == nil {
			v.rows = append(v.rows, row)
		}
	}
}

func (v *fakeVL) count() int { v.mu.Lock(); defer v.mu.Unlock(); return len(v.rows) }

func (v *fakeVL) setFail(fail bool) { v.mu.Lock(); defer v.mu.Unlock(); v.fail = fail }

func writeFrames(t *testing.T, dir string, n int) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o700))
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, `{"seq":%d,"t":%d,"from":"agent","msg":{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk"}}}}`+"\n", i, 1000+i)
	}
	testutil.WriteText(t, filepath.Join(dir, host.JournalFile), b.String())
}

func setup(t *testing.T) (*shipEnv, *fakeVL, *journal.Client, *journal.Shipper) {
	t.Helper()
	vl := &fakeVL{}
	srv := httptest.NewServer(vl)
	t.Cleanup(srv.Close)
	cfg := &config.Config{
		Pools:   map[string]config.Pool{"dev": {}},
		Journal: config.Journal{VictoriaLogs: &config.VictoriaLogs{URL: srv.URL}, LagMax: "1m"},
	}
	env := &shipEnv{t: t, cfg: cfg, dir: t.TempDir(), now: time.UnixMilli(1000)}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "s.db"), sqlite.Options{Now: func() time.Time { return env.now }})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	env.st = st
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Shutdown(context.Background()) })
	cl := journal.NewClient(cfg)
	require.NotNil(t, cl)
	sh := journal.NewShipper(journal.ShipOptions{
		Store:      st,
		Config:     func() *config.Config { return env.cfg },
		Now:        func() time.Time { return env.now },
		After:      func(time.Duration) <-chan time.Time { return make(chan time.Time) },
		SessionDir: env.sessionDir,
		Log:        slog.New(slog.DiscardHandler),
		Metrics:    m,
	})
	return env, vl, cl, sh
}

// TestPassShipsFromCursor: a pass ships frames after the session's
// ShippedSeq and saves the new cursor; the next pass ships only appends.
func TestPassShipsFromCursor(t *testing.T) {
	t.Parallel()
	env, vl, cl, sh := setup(t)
	s1 := env.addSession("dev", 2)
	writeFrames(t, env.sessionDir(s1), 5)

	n, err := sh.Pass(t.Context(), cl, false)
	require.NoError(t, err)
	assert.Equal(t, 3, n, "frames 3..5")
	assert.Equal(t, 3, vl.count())
	// The cursor waits shipSaveEvery for an open session.
	env.now = env.now.Add(time.Minute)
	_, err = sh.Pass(t.Context(), cl, false)
	require.NoError(t, err)
	assert.Equal(t, int64(5), env.cursor(s1))

	writeFrames(t, env.sessionDir(s1), 7)
	n, err = sh.Pass(t.Context(), cl, false)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Empty(t, sh.LagAttention(env.cfg))
}

// TestLagAttention: a failed insert keeps rows pending; once the oldest
// is older than lag_max the pool shows up, with the error.
func TestLagAttention(t *testing.T) {
	t.Parallel()
	env, vl, cl, sh := setup(t)
	s1 := env.addSession("dev", 0)
	writeFrames(t, env.sessionDir(s1), 2)
	vl.setFail(true)
	env.now = time.UnixMilli(1001).Add(2 * time.Minute)

	_, err := sh.Pass(t.Context(), cl, false)
	require.Error(t, err)
	items := sh.LagAttention(env.cfg)
	require.Len(t, items, 1)
	assert.Equal(t, "journal-lag:dev", items[0].ID)
	assert.Contains(t, items[0].Title, "HTTP 503")

	vl.setFail(false)
	n, err := sh.Pass(t.Context(), cl, true)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	assert.Empty(t, sh.LagAttention(env.cfg))
}

// TestPassTagsStepWork: a prompt for a step ticket resolves its run,
// workflow and step directly from the store.
func TestPassTagsStepWork(t *testing.T) {
	t.Parallel()
	env, vl, cl, sh := setup(t)
	ctx := t.Context()
	runFields, err := json.Marshal(domain.RunFields{Workflow: "pr-work", State: domain.RunRunning})
	require.NoError(t, err)
	runs, err := env.st.Apply(ctx, "test", store.Graph{Tickets: []store.NewTicket{{Project: "js", Kind: domain.KindRun, Fields: runFields}}})
	require.NoError(t, err)
	run := runs[0]
	stepFields, err := json.Marshal(domain.StepFields{Run: run.ID, Step: "review"})
	require.NoError(t, err)
	steps, err := env.st.Apply(ctx, "test", store.Graph{Tickets: []store.NewTicket{{Project: "js", Kind: domain.KindStep, ParentID: run.ID, Fields: stepFields}}})
	require.NoError(t, err)
	step := steps[0]
	s1 := env.addSession("dev", 0)

	dir := env.sessionDir(s1)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	prompt := fmt.Sprintf(`{"seq":1,"t":1001,"from":"controller","msg":{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{"_meta":{"jobshop/ticket":%q},"prompt":[]}}}`+"\n", step.ID)
	testutil.WriteText(t, filepath.Join(dir, host.JournalFile), prompt)

	n, err := sh.Pass(ctx, cl, false)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	vl.mu.Lock()
	defer vl.mu.Unlock()
	require.Len(t, vl.rows, 1)
	assert.Equal(t, step.ID, vl.rows[0]["ticket"])
	assert.Equal(t, run.ID, vl.rows[0]["run"])
	assert.Equal(t, "pr-work", vl.rows[0]["workflow"])
	assert.Equal(t, "review", vl.rows[0]["step"])
}
