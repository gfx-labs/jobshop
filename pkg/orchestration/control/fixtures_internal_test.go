package control

import (
	"encoding/json"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runtime"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func loadConfig(t *testing.T, root config.Root) *config.Config {
	t.Helper()
	cfg, err := config.Load(root)
	require.NoError(t, err)
	return cfg
}

func (c *Controller) reload() error { return c.reloadWith(c.ctx, "", nil) }

func newLiveConfig(cfg *config.Config, roots ...config.Root) (*liveConfig, error) {
	root := config.Root{Dir: "."}
	if len(roots) > 0 {
		root = roots[0]
	}
	snapshot, err := runtime.Prepare(cfg, root)
	if err != nil {
		return nil, err
	}
	return liveSnapshot(snapshot), nil
}

func installConfig(t *testing.T, c *Controller, cfg *config.Config) {
	t.Helper()
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	c.live.Store(lc)
}

// fixtureController opens the real store without starting the supervisor.
func fixtureController(t *testing.T, root config.Root, cfg *config.Config, clk *scanClock, events *eventstream.Hub) *Controller {
	t.Helper()
	opt := sqlite.Options{Prefix: func(p string) string { return p }}
	c := &Controller{
		root:   root,
		live:   new(atomic.Pointer[liveConfig]),
		ctx:    t.Context(),
		log:    slog.New(slog.DiscardHandler),
		events: events,
		super:  newSupervisor(),
	}
	installConfig(t, c, cfg)
	if clk != nil {
		opt.Now = clk.now
		c.opt.Clock = clk
	}
	if events != nil {
		opt.OnCommit = events.Kick
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(root.Dir, "db"), opt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	c.store = st
	return c
}

func testMetrics(t *testing.T) *telemetry.Metrics {
	t.Helper()
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	return m
}

func mkTicket(t *testing.T, c *Controller, nt store.NewTicket) domain.Ticket {
	t.Helper()
	if nt.Project == "" {
		nt.Project = "js"
	}
	if nt.Kind == "" {
		nt.Kind = domain.KindTask
	}
	tk, err := store.Create(t.Context(), c.store, "admin", nt)
	require.NoError(t, err)
	return tk
}

func mustGet(t *testing.T, c *Controller, id string) domain.Ticket {
	t.Helper()
	tk, err := c.store.Get(t.Context(), id)
	require.NoError(t, err)
	return tk
}

func mustList(t *testing.T, c *Controller, f store.Filter) []domain.Ticket {
	t.Helper()
	tickets, err := c.store.List(t.Context(), f)
	require.NoError(t, err)
	return tickets
}

func mustComments(t *testing.T, c *Controller, id string) []domain.Comment {
	t.Helper()
	comments, err := store.Comments(t.Context(), c.store, id)
	require.NoError(t, err)
	return comments
}

func mustChildren(t *testing.T, c *Controller, id string) []domain.Ticket {
	t.Helper()
	children, err := store.Children(t.Context(), c.store, id)
	require.NoError(t, err)
	return children
}

func mustClaim(t *testing.T, c *Controller, id, holder string) {
	t.Helper()
	_, _, err := c.store.Claim(t.Context(), id, holder, time.Hour)
	require.NoError(t, err)
}

func mustClose(t *testing.T, c *Controller, actor, id, resolution string) {
	t.Helper()
	_, err := store.Close(t.Context(), c.store, actor, id, nil, resolution)
	require.NoError(t, err)
}

func devTask(t *testing.T, c *Controller, title string) domain.Ticket {
	t.Helper()
	return mkTicket(t, c, store.NewTicket{Title: title, Pool: "dev"})
}

func fakeAgentSession(t *testing.T, c *Controller) domain.Ticket {
	t.Helper()
	return mkTicket(t, c, store.NewTicket{
		Kind:   domain.KindSession,
		Pool:   "dev",
		Fields: json.RawMessage(`{"agent":"fake"}`),
	})
}

const rulesBase = "projects:\n  js: {}\nagents:\n  fake:\n    command: x\npools:\n" +
	"  dev:\n    agent: fake\n    dir: /tmp\n    prompt: POOL-DEV\n" +
	"  plan:\n    agent: fake\n    dir: /tmp\n    prompt: POOL-PLAN\n" +
	"  chat:\n    agent: fake\n    dir: /tmp\n    type: chat\n    prompt: POOL-CHAT\n"

type bytesLog struct {
	b strings.Builder
}

func (l *bytesLog) Write(p []byte) (int, error) { return l.b.Write(p) }

func rulesController(t *testing.T, cfgYAML string) (*Controller, *bytesLog) {
	t.Helper()
	dir := t.TempDir()
	root := config.Root{Dir: dir}
	testutil.WriteText(t, filepath.Join(dir, config.FileName), cfgYAML)
	c := fixtureController(t, root, loadConfig(t, root), nil, nil)
	logs := &bytesLog{}
	c.log = slog.New(slog.NewTextHandler(logs, nil))
	return c, logs
}

// setConfig swaps c's config for cfgYAML, as a reload would.
func setConfig(t *testing.T, c *Controller, cfgYAML string) {
	t.Helper()
	testutil.WriteText(t, c.root.Config(), cfgYAML)
	installConfig(t, c, loadConfig(t, c.root))
}
