package tracker_test

import (
	"context"
	"encoding/json"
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
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type triggerHost struct {
	triggers.Host
	h *trackerHarness
}

func (h triggerHost) Config() *config.Config   { return h.h.cfg }
func (h triggerHost) Store() store.Store       { return h.h.st }
func (h triggerHost) Now() time.Time           { return h.h.clk.Now() }
func (h triggerHost) Started() time.Time       { return sqlitetest.DefaultTime }
func (h triggerHost) Log() *slog.Logger        { return h.h.log }
func (h triggerHost) Background() bool         { return false }
func (h triggerHost) Context() context.Context { return h.h.t.Context() }
func (h triggerHost) Go(fn func())             { h.h.wg.Go(fn) }
func (h triggerHost) Draining() bool           { return false }

func (h triggerHost) TriggerTook(context.Context, string, time.Duration) {}

func (h triggerHost) RunCheck(ctx context.Context, cmd string) (triggers.CommandRun, error) {
	if h.h.runCheck != nil {
		return h.h.runCheck(ctx, cmd)
	}
	return triggers.CommandRun{Exit: "code 1"}, nil
}

func (h triggerHost) Fire(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev triggers.Event) (domain.Ticket, error) {
	return h.h.svc.FireTriggerEvent(ctx, cfg, name, tr, key, ev)
}

func (h triggerHost) FireFinding(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, s triggers.Finding) (domain.Ticket, bool, error) {
	return h.h.svc.FireFinding(ctx, cfg, name, tr, s)
}

func (h triggerHost) LinearIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]triggers.Finding, error) {
	return h.h.svc.SignalLinearIssues(ctx, cfg, sig)
}

func (h triggerHost) LinearIssueBusy(ctx context.Context, key string) (bool, error) {
	return h.h.svc.Linear.HasOpenRun(ctx, key)
}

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
	threadSrc   threads.Source
	off         *offpass.Calls
	q           *queue.Service
	wg          sync.WaitGroup
	commentMu   sync.Mutex

	runCheck     func(context.Context, string) (triggers.CommandRun, error)
	inboxComment threads.Put
	ingestFn     func(context.Context)
	answerFn     func(context.Context, rpc.AnswerParams) error
	startRunFn   func(context.Context, *config.Config, rpc.RunStartParams, map[string]string) (domain.Ticket, bool, error)

	svc *tracker.Service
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
		off: &offpass.Calls{
			Context: t.Context,
			Now:     clk.Now,
			Wake:    func() {},
			Log:     testutil.DiscardLog(),
		},
	}
	t.Cleanup(h.wg.Wait)
	h.rebuild()
	return h
}

func (h *trackerHarness) rebuild() {
	h.svc = tracker.New(tracker.Dependencies{
		Root:           config.Root{Dir: h.dir},
		Host:           triggerHost{h: h},
		After:          h.clk.After,
		OffCalls:       func() *offpass.Calls { return h.off },
		Queue:          func() *queue.Service { return h.q },
		Credentials:    h.creds,
		IsOutage:       func(error) bool { return false },
		ActivitySource: func() activity.Source { return h.activitySrc },
		ThreadSource:   func() threads.Source { return h.threadSrc },
		LinearURL:      func() string { return h.linearURL },
		InboxActivity: func(ctx context.Context, items []rpc.ActivityItem) {
			h.svc.Activity.Admit(ctx, items)
		},
		InboxComment: func(ctx context.Context, th threads.Thread, cm threads.Comment) error {
			if h.inboxComment != nil {
				return h.inboxComment(ctx, th, cm)
			}
			return nil
		},
		Ingest: func(ctx context.Context) {
			if h.ingestFn != nil {
				h.ingestFn(ctx)
			}
		},
		Changed: func(time.Time) {},
		CommentOnce: func(ctx context.Context, id, text string) {
			h.commentMu.Lock()
			defer h.commentMu.Unlock()
			cs, err := store.Comments(ctx, h.st, id)
			if err != nil {
				return
			}
			for _, cm := range cs {
				if cm.Author == "controller" && cm.Body == text {
					return
				}
			}
			_, _ = store.AddComment(ctx, h.st, "controller", id, text)
		},
		Record: func(ctx context.Context, kind string, tk domain.Ticket, summary, fix string) {
			l := knowledge.ControllerLearning(ctx, h.st, kind, tk, summary, fix)
			_, _ = knowledge.AddLearning(ctx, h.st, l, tk.Project)
		},
		NotifySession: func(ctx context.Context, actor string, msg store.NewTicket, f domain.MessageFields) (domain.Ticket, error) {
			fields, err := json.Marshal(f)
			if err != nil {
				return domain.Ticket{}, err
			}
			msg.Kind, msg.Fields = domain.KindMessage, fields
			return store.Create(ctx, h.st, actor, msg)
		},
		Answer: func(ctx context.Context, p rpc.AnswerParams) error {
			if h.answerFn != nil {
				return h.answerFn(ctx, p)
			}
			return nil
		},
		SetPackMeta: func(ctx context.Context, actor, id, pack string, v any) (domain.Ticket, error) {
			return storetest.SetPackMeta(ctx, h.st, actor, id, pack, v)
		},
		StartRun: func(ctx context.Context, cfg *config.Config, p rpc.RunStartParams, m map[string]string) (domain.Ticket, bool, error) {
			if h.startRunFn != nil {
				return h.startRunFn(ctx, cfg, p, m)
			}
			return domain.Ticket{}, false, fmt.Errorf("StartRun not configured")
		},
		FindingTitle: func(context.Context, *config.Config, config.Trigger, triggers.Finding, string, string) (string, error) {
			return "", nil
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
