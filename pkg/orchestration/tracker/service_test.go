package tracker_test

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type triggerHost struct {
	triggers.Host
	cfg func() *config.Config
	st  store.Store
	now func() time.Time
	log func() *slog.Logger
}

func (h triggerHost) Config() *config.Config { return h.cfg() }
func (h triggerHost) Store() store.Store     { return h.st }
func (h triggerHost) Now() time.Time         { return h.now() }
func (h triggerHost) Log() *slog.Logger      { return h.log() }

type fakeCreds struct {
	mu      sync.Mutex
	tokenFn func(ctx context.Context, name string, id config.Identity, target string) (rpc.IdentityTokenResult, error)
	renewFn func(ctx context.Context, name string, id config.Identity, target, stale string) (rpc.IdentityTokenResult, error)
	loginFn func(ctx context.Context, name string, id config.Identity) (string, error)
}

func (c *fakeCreds) CanMint() bool { return true }

func (c *fakeCreds) Token(ctx context.Context, name string, id config.Identity, target string) (rpc.IdentityTokenResult, error) {
	c.mu.Lock()
	fn := c.tokenFn
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, name, id, target)
	}
	if !id.TokenFile.IsZero() {
		b, err := config.ReadSecret(ctx, id.TokenFile)
		if err != nil {
			return rpc.IdentityTokenResult{}, err
		}
		return rpc.IdentityTokenResult{Token: strings.TrimSpace(string(b))}, nil
	}
	return rpc.IdentityTokenResult{}, fmt.Errorf("no token configured for %s", name)
}

func (c *fakeCreds) Renew(ctx context.Context, name string, id config.Identity, target, stale string) (rpc.IdentityTokenResult, error) {
	c.mu.Lock()
	fn := c.renewFn
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, name, id, target, stale)
	}
	return c.Token(ctx, name, id, target)
}

func (c *fakeCreds) Probe(context.Context, string, config.Identity, string) error { return nil }

func (c *fakeCreds) Login(ctx context.Context, name string, id config.Identity) (string, error) {
	c.mu.Lock()
	fn := c.loginFn
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, name, id)
	}
	return "", nil
}

type trackerHarness struct {
	t           *testing.T
	dir         string
	st          store.Store
	clk         *clock.Fake
	cfg         *config.Config
	log         *slog.Logger
	creds       *fakeCreds
	linearURL   string
	activitySrc activity.Source
	svc         *tracker.Service
}

func newTrackerHarness(t *testing.T, cfg *config.Config) *trackerHarness {
	t.Helper()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	if cfg == nil {
		cfg = &config.Config{
			DefaultProject: "js",
			Projects:       map[string]config.Project{"js": {}},
			Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		}
	}
	h := &trackerHarness{
		t:     t,
		dir:   dir,
		st:    st,
		clk:   clk,
		cfg:   cfg,
		log:   testutil.DiscardLog(),
		creds: &fakeCreds{},
	}
	h.rebuild()
	return h
}

func (h *trackerHarness) rebuild() {
	h.svc = tracker.New(tracker.Dependencies{
		Root: config.Root{Dir: h.dir},
		Host: triggerHost{
			cfg: func() *config.Config { return h.cfg },
			st:  h.st,
			now: h.clk.Now,
			log: func() *slog.Logger { return h.log },
		},
		After:          h.clk.After,
		Credentials:    h.creds,
		IsOutage:       func(error) bool { return false },
		ActivitySource: func() activity.Source { return h.activitySrc },
		LinearURL:      func() string { return h.linearURL },
		InboxActivity: func(ctx context.Context, items []rpc.ActivityItem) {
			h.svc.Activity.Admit(ctx, items)
		},
		Ingest:  func(context.Context) {},
		Changed: func(time.Time) {},
		Record: func(ctx context.Context, kind string, tk domain.Ticket, summary, fix string) {
			l := knowledge.ControllerLearning(ctx, h.st, kind, tk, summary, fix)
			_, _ = knowledge.AddLearning(ctx, h.st, l, tk.Project)
		},
	})
}

func TestLinearIntakeRPC(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		Triggers: map[string]config.Trigger{
			"scan": {When: config.TriggerWhen{Scan: []config.ScanSignal{
				{Signal: config.SignalLinearIssueNoRun, Team: "ENG", States: "Todo, Backlog"},
			}}},
		},
	}
	h := newTrackerHarness(t, cfg)

	res, err := h.svc.LinearIntake(rpc.LinearIntakeParams{Team: "eng"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true, States: []string{"Todo", "Backlog"}}, res)

	res, err = h.svc.LinearIntake(rpc.LinearIntakeParams{Team: "OPS"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{}, res)

	_, err = h.svc.LinearIntake(rpc.LinearIntakeParams{})
	require.ErrorIs(t, err, domain.ErrInvalid)

	cfg.Triggers["scan"] = config.Trigger{When: config.TriggerWhen{Scan: []config.ScanSignal{
		{Signal: config.SignalLinearIssueNoRun, Team: "ENG"},
	}}}
	res, err = h.svc.LinearIntake(rpc.LinearIntakeParams{Team: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true}, res)
}
