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
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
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
		case strings.Contains(q.Query, "team(id"):
			out(map[string]any{"team": map[string]any{
				"id": "t", "key": "ENG", "states": map[string]any{"nodes": []any{}}, "labels": map[string]any{"nodes": []any{}},
				"members": map[string]any{"nodes": []any{map[string]any{"id": "u1", "name": "Wile", "displayName": "wile", "email": "w@acme", "url": "https://linear.app/acme/profiles/wile"}}},
			}})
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
	cfg            *config.Config
	st             store.Store
	clk            *clock.Fake
	client         *linear.Client
	err            error
	ghIssueOpen    func(context.Context, *config.Config, linear.GitHubDep) (bool, error)
	answerQuestion func(context.Context, string, string, string) error
}

func (h *linearHost) Config() *config.Config   { return h.cfg }
func (h *linearHost) Now() time.Time           { return h.clk.Now() }
func (h *linearHost) Log() *slog.Logger        { return testutil.DiscardLog() }
func (h *linearHost) Context() context.Context { return context.Background() }
func (h *linearHost) CanMint() bool            { return true }

func (h *linearHost) GitHubIssueOpen(ctx context.Context, cfg *config.Config, d linear.GitHubDep) (bool, error) {
	if h.ghIssueOpen != nil {
		return h.ghIssueOpen(ctx, cfg, d)
	}
	return false, nil
}

func (h *linearHost) AnswerQuestion(ctx context.Context, id, text, from string) error {
	if h.answerQuestion != nil {
		return h.answerQuestion(ctx, id, text, from)
	}
	return nil
}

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

// linearContextReply answers a context read (JOB-68): ENG-7 is blocked in
// Linear, ENG-8 depends on an open GitHub issue (acme/lib#155), ENG-9 on
// a closed one; any other issue has neither.
func linearContextReply(body []byte) string {
	var q struct {
		Variables struct {
			ID string `json:"id"`
		} `json:"variables"`
	}
	_ = json.Unmarshal(body, &q)
	desc, inv := "", ""
	switch q.Variables.ID {
	case "ENG-7":
		inv = `{"type":"blocks","issue":{"identifier":"OPS-1","title":"x","state":{"name":"Todo","type":"unstarted"}}}`
	case "ENG-8":
		desc = "Depends on lib#155 (https://github.com/acme/lib/issues/155): x"
	case "ENG-9":
		desc = "Depends on acme/lib#154"
	}
	db, _ := json.Marshal(desc)
	return `{"data":{"issue":{"id":"i","identifier":"` + q.Variables.ID + `","title":"t","description":` + string(db) +
		`,"state":{"name":"Todo","type":"unstarted"},"team":{"key":"ENG"},"labels":{"nodes":[]},"children":{"nodes":[]},"relations":{"nodes":[]},"inverseRelations":{"nodes":[` + inv + `]},"comments":{"nodes":[]}}}}`
}

// TestLinearIntake (#287): Signal authenticates to Linear, filters by state,
// label, skip_label and open runs, caches reads for the poll interval and
// re-reads once the interval passes.
func TestLinearIntake(t *testing.T) {
	t.Parallel()
	var reads atomic.Int32
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "lin_api_test" {
			_, _ = w.Write([]byte(`{"errors":[{"message":"Authentication required"}]}`))
			return
		}
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "issue(id:") {
			_, _ = w.Write([]byte(linearContextReply(b)))
			return
		}
		reads.Add(1)
		issue := func(id, state, typ, label string) string {
			return `{"identifier":"` + id + `","title":"t ` + id + `","url":"u","updatedAt":"2026-11-01T00:00:00Z","state":{"id":"s","name":"` + state + `","type":"` + typ + `"},"assignee":null,"labels":{"nodes":[{"name":"` + label + `"}]}}`
		}
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[` +
			issue("ENG-1", "Todo", "unstarted", "agent") + `,` +
			issue("ENG-2", "Todo", "unstarted", "Needs-Human") + `,` +
			issue("ENG-3", "In Review", "started", "agent") + `,` +
			issue("ENG-4", "Backlog", "backlog", "agent") + `,` +
			issue("ENG-5", "Todo", "unstarted", "other") + `,` +
			issue("ENG-6", "Todo", "completed", "agent") +
			`],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)

	st, clk := sqlitetest.Open(t)
	cfg := &config.Config{
		Identities: map[string]config.Identity{"lin": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}}},
	}
	svc := linearsvc.New(&linearHost{cfg: cfg, st: st, clk: clk, client: linear.New(gql.URL, apicall.Static("lin_api_test"))})
	ctx := t.Context()

	// ENG-4 already has an open run (matched case-insensitively).
	storetest.CreateRun(t, st, "pr-work", "linear-ENG-4", json.RawMessage(`{"linear":{"issue":"eng-4"}}`))

	sig := config.ScanSignal{
		Signal: config.SignalLinearIssueNoRun, Team: "ENG",
		States: "Todo, Backlog", Labels: "agent", SkipLabels: "needs-human", Poll: "5m",
	}
	want := []linearsvc.Finding{{Subject: "ENG-1", Detail: "Todo, no run: t ENG-1"}}

	found, pending, err := svc.Signal(ctx, cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Equal(t, want, found)
	assert.Equal(t, int32(1), reads.Load())

	// Within the poll interval the cached read is used.
	found, pending, err = svc.Signal(ctx, cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Equal(t, want, found)
	assert.Equal(t, int32(1), reads.Load(), "within the poll interval the cached read is used")

	// Once ENG-1 gets an open run it is excluded immediately, and Linear is
	// re-read after the poll interval passes.
	storetest.CreateRun(t, st, "pr-work", "linear-ENG-1", json.RawMessage(`{"linear":{"issue":"ENG-1"}}`))
	found, pending, err = svc.Signal(ctx, cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Empty(t, found)
	assert.Equal(t, int32(1), reads.Load())

	clk.Advance(6 * time.Minute)
	found, pending, err = svc.Signal(ctx, cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Empty(t, found)
	assert.Equal(t, int32(2), reads.Load(), "re-read after the poll interval")
}

// TestLinearIntakeBlocked (JOB-68): an issue with an open Linear blocker
// or an open stated GitHub dependency is no finding; a closed dependency
// does not block.
func TestLinearIntakeBlocked(t *testing.T) {
	t.Parallel()
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "issue(id:") {
			_, _ = w.Write([]byte(linearContextReply(b)))
			return
		}
		issue := func(id string) string {
			return `{"identifier":"` + id + `","title":"t","url":"u","updatedAt":"2026-11-01T00:00:00Z","state":{"id":"s","name":"Todo","type":"unstarted"},"assignee":null,"labels":{"nodes":[{"name":"agent"}]}}`
		}
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[` + issue("ENG-7") + `,` + issue("ENG-8") + `,` + issue("ENG-9") +
			`],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)

	st, clk := sqlitetest.Open(t)
	cfg := &config.Config{
		Identities: map[string]config.Identity{"lin": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}}},
		Workflows:  map[string]config.Workflow{"pr-work": {Tracker: config.TrackerLinear, Repo: "acme/app"}},
	}
	var asked []string
	h := &linearHost{
		cfg: cfg, st: st, clk: clk, client: linear.New(gql.URL, apicall.Static("lin_api_test")),
		ghIssueOpen: func(_ context.Context, _ *config.Config, d linear.GitHubDep) (bool, error) {
			asked = append(asked, d.String())
			return d.String() == "acme/lib#155", nil
		},
	}
	svc := linearsvc.New(h)
	sig := config.ScanSignal{Signal: config.SignalLinearIssueNoRun, Team: "ENG", States: "Todo, Backlog", Labels: "agent", Poll: "5m"}

	found, pending, err := svc.Signal(t.Context(), cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Equal(t, []linearsvc.Finding{{Subject: "ENG-9", Detail: "Todo, no run: t"}}, found)
	assert.Equal(t, []string{"acme/lib#155", "acme/lib#154"}, asked, "bare repo takes the pr-work repo owner")
}

// TestLinearIntakeGrace (JOB-26): with grace set, an issue updated within
// the grace window is skipped until the window passes.
func TestLinearIntakeGrace(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	oldAt := clk.Now().Add(-10 * time.Minute).Format(time.RFC3339)
	recentAt := clk.Now().Add(-2 * time.Minute).Format(time.RFC3339)
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "issue(id:") {
			_, _ = w.Write([]byte(linearContextReply(b)))
			return
		}
		issue := func(id, updated string) string {
			return `{"identifier":"` + id + `","title":"t","url":"u","updatedAt":"` + updated + `","state":{"id":"s","name":"Todo","type":"unstarted"},"assignee":null,"labels":{"nodes":[{"name":"agent"}]}}`
		}
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[` +
			issue("ENG-1", oldAt) + `,` +
			issue("ENG-2", recentAt) +
			`],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)

	cfg := &config.Config{
		Identities: map[string]config.Identity{"lin": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}}},
	}
	svc := linearsvc.New(&linearHost{cfg: cfg, st: st, clk: clk, client: linear.New(gql.URL, apicall.Static("lin_api_test"))})
	sig := config.ScanSignal{Signal: config.SignalLinearIssueNoRun, Team: "ENG", States: "Todo", Labels: "agent", Poll: "5m", Grace: "5m"}
	ctx := t.Context()

	found, pending, err := svc.Signal(ctx, cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Equal(t, []linearsvc.Finding{{Subject: "ENG-1", Detail: "Todo, no run: t"}}, found, "ENG-2 is inside the grace window")

	clk.Advance(2 * time.Minute)
	found, pending, err = svc.Signal(ctx, cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Equal(t, []linearsvc.Finding{{Subject: "ENG-1", Detail: "Todo, no run: t"}}, found, "still inside grace at 4m")

	clk.Advance(time.Minute)
	found, pending, err = svc.Signal(ctx, cfg, sig)
	require.NoError(t, err)
	assert.False(t, pending)
	assert.Equal(t, []linearsvc.Finding{
		{Subject: "ENG-1", Detail: "Todo, no run: t"},
		{Subject: "ENG-2", Detail: "Todo, no run: t"},
	}, found, "past the grace window")
}

// TestLinearAgentSessionEnded: SweepSessions ends open agent sessions and
// throttles polling; an AgentSessionEvent webhook forces an immediate sweep,
// leaving finished sessions alone.
func TestLinearAgentSessionEnded(t *testing.T) {
	t.Parallel()
	var (
		mu       sync.Mutex
		sessions = map[string]string{"s-old": "complete", "s-new": "pending"}
		answered []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		switch {
		case strings.Contains(string(b), "agentSessions("):
			mu.Lock()
			var nodes []any
			for id, st := range sessions {
				nodes = append(nodes, map[string]any{
					"id": id, "status": st, "appUser": map[string]any{"id": "app-user"},
					"issue": map[string]any{"identifier": "ENG-5", "team": map[string]any{"id": "t", "key": "ENG"}},
				})
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
				"viewer":        map[string]any{"id": "app-user"},
				"agentSessions": map[string]any{"nodes": nodes},
			}})
		case strings.Contains(string(b), "agentActivityCreate"):
			var req struct {
				Variables struct {
					S string `json:"s"`
				} `json:"variables"`
			}
			_ = json.Unmarshal(b, &req)
			mu.Lock()
			sessions[req.Variables.S] = "complete"
			answered = append(answered, req.Variables.S)
			mu.Unlock()
			_, _ = io.WriteString(w, `{"data":{"agentActivityCreate":{"success":true}}}`)
		default:
			_, _ = io.WriteString(w, `{"data":{}}`)
		}
	}))
	t.Cleanup(srv.Close)

	st, clk := sqlitetest.Open(t)
	cfg := &config.Config{
		Identities: map[string]config.Identity{"lapp": {Kind: config.IdentityLinearApp, Workspace: "acme", Teams: []string{"ENG"}}},
	}
	svc := linearsvc.New(&linearHost{cfg: cfg, st: st, clk: clk, client: linear.New(srv.URL, apicall.Static("oauth-tok"))})
	ctx := t.Context()

	svc.SweepSessions(ctx, cfg, false) // takes the poll slot and ends s-new
	mu.Lock()
	assert.Equal(t, []string{"s-new"}, answered)
	answered, sessions["s-new2"] = nil, "pending"
	mu.Unlock()

	svc.SweepSessions(ctx, cfg, false)
	mu.Lock()
	assert.Empty(t, answered, "polling waits for the interval")
	mu.Unlock()

	require.NoError(t, svc.Event(ctx, "lapp", ingest.LinearEvent{
		Action: "created", Type: ingest.AgentSessionEvent, OrganizationID: "org-1",
	}))
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"s-new2"}, answered)
	assert.Equal(t, map[string]string{"s-old": "complete", "s-new": "complete", "s-new2": "complete"}, sessions)
}

// TestLinearAskOff (JOB-114): with linear.ask_on_issue off nothing new is
// posted or labelled, and a reply under an earlier ask comment is not
// taken as a question answer (leaving it as an ordinary comment).
func TestLinearAskOff(t *testing.T) {
	t.Parallel()
	svc, h, ask := newAskHarness(t)
	ctx := t.Context()

	q := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindMessage, Title: "Question", Body: "Keep the old login page?",
		Labels: []string{attention.NeedsHumanLabel},
		Fields: json.RawMessage(`{"to":"human","from":"s1"}`),
		Meta:   json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5","human":"wile"}}`),
	})
	// Posted while the switch was on.
	svc.SweepAsks(ctx, h.cfg)
	a, ok := linearsvc.AskOf(storetest.Get(t, h.st, q.ID))
	require.True(t, ok)
	require.NotEmpty(t, a.Comment)

	h.cfg.Linear.AskOnIssue = false
	esc := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindTask, Title: "Escalate run r1", Body: "Run r1 needs a human.",
		Labels: []string{attention.NeedsHumanLabel},
		Meta:   json.RawMessage(`{"linear":{"issue":"ENG-5"},"run":{"id":"r1","escalation":"r1/1"}}`),
	})
	svc.SweepAsks(ctx, h.cfg)
	ask.mu.Lock()
	creates := ask.creates
	ask.mu.Unlock()
	assert.Equal(t, 1, creates, "nothing new posted")
	_, ok = linearsvc.AskOf(storetest.Get(t, h.st, esc.ID))
	assert.False(t, ok, "escalation stays on Desk")

	var answers []string
	h.answerQuestion = func(_ context.Context, id, text, from string) error {
		answers = append(answers, id+":"+from+":"+text)
		return nil
	}
	replies := []linearsvc.Reply{{Parent: a.Comment, Body: "yes, keep it", Author: "Wile"}}
	assert.Equal(t, []bool{false}, svc.Answers(ctx, "ENG-5", replies), "reply stays an ordinary comment")
	assert.Empty(t, answers)

	// Re-enabling AskOnIssue proves the refusal above came from the switch.
	h.cfg.Linear.AskOnIssue = true
	assert.Equal(t, []bool{true}, svc.Answers(ctx, "ENG-5", replies))
	assert.Equal(t, []string{q.ID + ":Wile:yes, keep it"}, answers)
}
