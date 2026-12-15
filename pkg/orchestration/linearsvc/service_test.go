package linearsvc_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type askServer struct {
	mu       sync.Mutex
	now      func() time.Time
	comments []map[string]any
	labels   []string
	creates  int
}

func (f *askServer) serve(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		f.mu.Lock()
		defer f.mu.Unlock()
		out := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
		switch {
		case strings.Contains(q.Query, "commentCreate"):
			in, _ := q.Variables["input"].(map[string]any)
			f.creates++
			id, _ := in["id"].(string)
			f.comments = append(f.comments, map[string]any{"id": id, "body": in["body"], "url": "https://linear.app/c/" + id, "createdAt": f.now().Format(time.RFC3339Nano), "user": map[string]any{"name": "jobshop", "isMe": true}})
			out(map[string]any{"commentCreate": map[string]any{"success": true, "comment": map[string]any{"id": id, "url": "https://linear.app/c/" + id}}})
		case strings.Contains(q.Query, "issueLabels("):
			out(map[string]any{"issueLabels": map[string]any{"nodes": []any{map[string]any{"id": "lab-blocked", "team": nil}}}})
		case strings.Contains(q.Query, "issueAddLabel"):
			if !slices.Contains(f.labels, linearsvc.BlockedLabel) {
				f.labels = append(f.labels, linearsvc.BlockedLabel)
			}
			out(map[string]any{"issueAddLabel": map[string]any{"success": true}})
		default:
			out(map[string]any{"issue": map[string]any{"id": "iss-5", "identifier": "ENG-5", "title": "Fix login", "url": "https://linear.app/acme/issue/ENG-5", "team": map[string]any{"id": "t", "key": "ENG"}, "comments": map[string]any{"nodes": []any{}}}})
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

type linearHost struct {
	linearsvc.Host
	cfg    *config.Config
	st     store.Store
	clk    *clock.Fake
	client *linear.Client
	err    error
}

func (h *linearHost) Config() *config.Config { return h.cfg }
func (h *linearHost) Now() time.Time         { return h.clk.Now() }
func (h *linearHost) Log() *slog.Logger      { return testutil.DiscardLog() }
func (h *linearHost) CanMint() bool          { return true }

func (h *linearHost) Client(string) *linear.Client { return h.client }

func (h *linearHost) ClientIn(_ *config.Config, _ string) (*linear.Client, error) {
	if h.err != nil {
		return nil, h.err
	}
	return h.client, nil
}

func (h *linearHost) OffGo(_, _ string, _ time.Duration, fn func(context.Context)) bool {
	fn(context.Background())
	return true
}

func (h *linearHost) OffTick(ctx context.Context, _, _ string, _ time.Duration, run func(context.Context) (any, error)) (any, bool, error) {
	v, err := run(ctx)
	return v, false, err
}

func (h *linearHost) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	return h.st.List(ctx, f)
}

func (h *linearHost) Get(ctx context.Context, id string) (domain.Ticket, error) {
	return h.st.Get(ctx, id)
}

func (h *linearHost) OpenNeedsHuman(ctx context.Context, kind domain.Kind) ([]domain.Ticket, error) {
	return h.st.List(ctx, store.Filter{Kind: kind, Label: attention.NeedsHumanLabel, Statuses: domain.OpenStatuses})
}

func (h *linearHost) IsQuestion(t domain.Ticket) bool { return t.Kind == domain.KindMessage }

func (h *linearHost) IsEscalation(t domain.Ticket) bool {
	return t.Kind == domain.KindTask && domain.MetaString(t.Meta, domain.MetaRun, "escalation") != ""
}

func (h *linearHost) SetMeta(ctx context.Context, id, pack string, v any) error {
	_, err := storetest.SetPackMeta(ctx, h.st, "controller", id, pack, v)
	return err
}

func (h *linearHost) Comment(ctx context.Context, id, text string) error {
	_, err := store.AddComment(ctx, h.st, "controller", id, text)
	return err
}

type testKeyStore struct {
	st      store.Store
	project string
}

func (k testKeyStore) Claim(ctx context.Context, key, op string) (string, bool, bool, error) {
	w, err := writekey.Claim(ctx, k.st, k.project+":"+key, op, "controller")
	if err != nil {
		return "", false, false, err
	}
	return w.Result, w.Done, !w.Done && !w.New, nil
}

func (k testKeyStore) Finish(ctx context.Context, key, result string) (string, error) {
	w, err := writekey.Finish(ctx, k.st, k.project+":"+key, result)
	return w.Result, err
}

func (h *linearHost) Keys(project string) linear.KeyStore {
	return testKeyStore{st: h.st, project: project}
}

func newAskHarness(t *testing.T) (*linearsvc.Service, *linearHost, *askServer) {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	ask := &askServer{now: clk.Now}
	srv := ask.serve(t)
	cfg := &config.Config{
		Identities: map[string]config.Identity{"lin": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}}},
		Linear:     config.Linear{AskOnIssue: true},
	}
	cl := linear.New(srv.URL, apicall.Static("lin_api_x"))
	h := &linearHost{cfg: cfg, st: st, clk: clk, client: cl}
	return linearsvc.New(h), h, ask
}

func TestSweepAsksEscalationAndRetry(t *testing.T) {
	t.Parallel()
	svc, h, ask := newAskHarness(t)
	ctx := t.Context()

	esc := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindTask, Title: "Escalate run r1", Body: "Run r1 needs a human.\n\n## Step 0 implement: failed\n- long",
		Labels: []string{attention.NeedsHumanLabel},
		Meta:   json.RawMessage(`{"linear":{"issue":"ENG-5"},"run":{"id":"r1","escalation":"r1/1"}}`),
	})
	gh := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindTask, Title: "Escalate run r2", Body: "Run r2",
		Labels: []string{attention.NeedsHumanLabel},
		Meta:   json.RawMessage(`{"github":{"repo":"acme/app","issue":3},"run":{"id":"r2","escalation":"r2/1"}}`),
	})

	svc.SweepAsks(ctx, h.cfg)
	svc.SweepAsks(ctx, h.cfg)
	ask.mu.Lock()
	creates, labels := ask.creates, slices.Clone(ask.labels)
	body, _ := ask.comments[0]["body"].(string)
	ask.mu.Unlock()
	assert.Equal(t, 1, creates, "posted once")
	assert.Empty(t, labels, "escalations do not block intake")
	assert.Contains(t, body, "Run r1 needs a human.")
	assert.NotContains(t, body, "## Step", "summary only")
	assert.Contains(t, body, esc.ID)
	_, ok := linearsvc.AskOf(storetest.Get(t, h.st, gh.ID))
	assert.False(t, ok, "non-Linear runs unchanged")

	// Crash after post before meta.linear_ask saved: write key replays stored result.
	got := storetest.Get(t, h.st, esc.ID)
	_, err := h.st.Update(ctx, "admin", esc.ID, store.Update{
		Meta: json.RawMessage(`{"linear":{"issue":"ENG-5"},"run":{"id":"r1","escalation":"r1/1"}}`), IfRevision: got.Revision,
	})
	require.NoError(t, err)
	svc.SweepAsks(ctx, h.cfg)
	ask.mu.Lock()
	assert.Equal(t, 1, ask.creates, "key done: stored result replayed")
	ask.mu.Unlock()
	_, ok = linearsvc.AskOf(storetest.Get(t, h.st, esc.ID))
	assert.True(t, ok, "meta.linear_ask restored from stored result")
}

func TestHasOpenRunAndIntakeOffAndWebhookOff(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	ctx := t.Context()
	cfg := &config.Config{}
	h := &linearHost{cfg: cfg, st: st, clk: clk, err: errors.New("token file missing")}
	svc := linearsvc.New(h)

	// HasOpenRun detects open runs for the Linear issue key case-insensitively.
	busy, err := svc.HasOpenRun(ctx, "eng-7")
	require.NoError(t, err)
	assert.False(t, busy)
	storetest.CreateRun(t, st, "pr-work", "linear-ENG-7", json.RawMessage(`{"linear":{"issue":"ENG-7"}}`))
	busy, err = svc.HasOpenRun(ctx, "eng-7")
	require.NoError(t, err)
	assert.True(t, busy)

	// Signal with no team or missing client returns no findings, no error.
	found, pending, err := svc.Signal(ctx, cfg, config.ScanSignal{Signal: config.SignalLinearIssueNoRun})
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Empty(t, found)

	found, pending, err = svc.Signal(ctx, cfg, config.ScanSignal{Signal: config.SignalLinearIssueNoRun, Team: "ENG"})
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Empty(t, found)

	// Serve with no webhook_listen is a clean no-op.
	require.NoError(t, svc.Serve())
}
