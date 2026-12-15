package control

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ghCall is one request the fake GitHub saw.
type ghCall struct {
	Method, Path string
	Body         map[string]any
}

// decisionGitHub serves testdata/github_decision.json (responses
// recorded from acphost#56) and records each call.
func decisionGitHub(t *testing.T) (*httptest.Server, func() []ghCall) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "github_decision.json"))
	require.NoError(t, err)
	var rec map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &rec))
	var mu sync.Mutex
	var calls []ghCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer ghp_x", r.Header.Get("Authorization"))
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		mu.Lock()
		calls = append(calls, ghCall{r.Method, r.URL.Path, body})
		mu.Unlock()
		key := ""
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/issues/56/labels":
			key = "labels_add"
		case r.Method == http.MethodDelete && r.URL.Path == "/repos/acme/app/issues/56/labels/proposed":
			key = "labels_remove"
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/issues/56/comments":
			w.WriteHeader(http.StatusCreated)
			key = "comment"
		case r.Method == http.MethodPatch && r.URL.Path == "/repos/acme/app/issues/56":
			key = "issue_closed"
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Not Found"}`))
			return
		}
		_, _ = w.Write(rec[key])
	}))
	t.Cleanup(srv.Close)
	return srv, func() []ghCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]ghCall(nil), calls...)
	}
}

func decisionController(t *testing.T) (*Controller, *scanClock, func() []ghCall) {
	t.Helper()
	c, clk, _ := subController(t)
	srv, calls := decisionGitHub(t)
	pat := filepath.Join(t.TempDir(), "pat")
	require.NoError(t, os.WriteFile(pat, []byte("ghp_x\n"), 0o600))
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"me": {Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"acme/*"}, APIURL: srv.URL}}
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	c.minter = identity.NewMinter()
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	return c, clk, calls
}

// proposal makes the decision ticket and a planner ticket parked on it
// for 24h, as the planner did before #603.
func proposal(t *testing.T, c *Controller, clk *scanClock) (domain.Ticket, domain.Ticket) {
	t.Helper()
	d := mkTicket(t, c, store.NewTicket{Title: "Proposed target: v0.5.0 (#56)", Pool: "dev", Labels: []string{proposedLabel}, Meta: json.RawMessage(`{"github":{"repo":"acme/app","issue":56}}`)})
	parked := mkTicket(t, c, store.NewTicket{Title: "Plan: waiting on approval of acme/app#56", Pool: "dev", DeferUntil: clk.now().Add(24 * time.Hour)})
	other := mkTicket(t, c, store.NewTicket{Title: "Unrelated #560", Pool: "dev", DeferUntil: clk.now().Add(24 * time.Hour)})
	t.Cleanup(func() {
		got, err := c.store.Get(context.Background(), other.ID)
		require.NoError(t, err)
		assert.True(t, got.DeferUntil.After(clk.now()), "#560 is not #56")
	})
	return d, parked
}

func TestDecisionApprove(t *testing.T) {
	t.Parallel()
	c, clk, calls := decisionController(t)
	ctx := t.Context()
	d, parked := proposal(t, c, clk)
	out, err := c.decisionResolve(ctx, scope{admin: true, actor: "desk:alice"}, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionApprove, Note: "go"})
	require.NoError(t, err)
	res := out.(rpc.DecisionResolveResult)
	assert.Equal(t, "approved", res.Ticket.Resolution)
	assert.Equal(t, []string{parked.ID}, res.Undeferred)
	got := calls()
	require.Len(t, got, 3)
	assert.Equal(t, ghCall{"POST", "/repos/acme/app/issues/56/labels", map[string]any{"labels": []any{"target"}}}, got[0])
	assert.Equal(t, ghCall{"DELETE", "/repos/acme/app/issues/56/labels/proposed", nil}, got[1])
	assert.Equal(t, "POST", got[2].Method)
	assert.Equal(t, "Approved as target by desk:alice.\n\ngo", got[2].Body["body"])
	p, err := c.store.Get(ctx, parked.ID)
	require.NoError(t, err)
	assert.True(t, p.DeferUntil.IsZero(), "the parked planner ticket is ready now")

	_, err = c.decisionResolve(ctx, scope{admin: true, actor: "x"}, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionApprove})
	require.ErrorIs(t, err, domain.ErrClosed, "a second click does not act twice")
}

func TestDecisionReject(t *testing.T) {
	t.Parallel()
	c, clk, calls := decisionController(t)
	d, parked := proposal(t, c, clk)
	out, err := c.decisionResolve(t.Context(), scope{admin: true, actor: "desk:alice"}, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionReject})
	require.NoError(t, err)
	res := out.(rpc.DecisionResolveResult)
	assert.Equal(t, "rejected", res.Ticket.Resolution)
	assert.Equal(t, []string{parked.ID}, res.Undeferred)
	got := calls()
	require.Len(t, got, 2)
	assert.Equal(t, "/repos/acme/app/issues/56/comments", got[0].Path)
	assert.Equal(t, ghCall{"PATCH", "/repos/acme/app/issues/56", map[string]any{"state": "closed", "state_reason": "not_planned"}}, got[1])
}

func TestDecisionDismiss(t *testing.T) {
	t.Parallel()
	c, clk, calls := decisionController(t)
	ctx := t.Context()
	d, parked := proposal(t, c, clk)
	out, err := c.decisionResolve(ctx, scope{admin: true, actor: "desk:alice"}, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionDismiss})
	require.NoError(t, err)
	res := out.(rpc.DecisionResolveResult)
	assert.Equal(t, "dismissed", res.Ticket.Resolution)
	assert.Equal(t, []string{parked.ID}, res.Undeferred)
	assert.Empty(t, calls(), "the issue is left as is")
	items, err := c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	for _, it := range items {
		assert.NotEqual(t, d.ID, it.ID, "dismissed is gone from attention")
	}
}

// TestDecisionGrant: sessions need decision-resolve; ticket.undefer needs
// ticket-undefer and stays in the session's project.
func TestDecisionGrant(t *testing.T) {
	t.Parallel()
	c, clk, _ := decisionController(t)
	ctx := t.Context()
	d, parked := proposal(t, c, clk)
	sc := scope{actor: "js-s1", session: "js-s1", project: "js", pool: "dev"}
	_, err := c.decisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionDismiss})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	_, err = c.ticketUndefer(ctx, sc, rpc.IDParams{ID: parked.ID})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	cfg := *c.config()
	pools := map[string]config.Pool{}
	for k, v := range cfg.Pools {
		pools[k] = v
	}
	p := pools["dev"]
	p.Admin = []string{grantTicketUndefer, grantDecisionResolve}
	pools["dev"] = p
	cfg.Pools = pools
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)

	out, err := c.ticketUndefer(ctx, sc, rpc.IDParams{ID: parked.ID})
	require.NoError(t, err)
	assert.True(t, out.(domain.Ticket).DeferUntil.IsZero())
	_, err = c.ticketUndefer(ctx, scope{actor: "x", session: "x", project: "other", pool: "dev"}, rpc.IDParams{ID: parked.ID})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	_, err = c.decisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionDismiss})
	require.NoError(t, err)
}

// TestWaitLabel: github.label clears when the issue gains the label, and
// when it is closed.
func TestWaitLabel(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	raw, err := os.ReadFile(filepath.Join("testdata", "github_decision.json"))
	require.NoError(t, err)
	var rec map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &rec))
	tk := mkTicket(t, c, store.NewTicket{Title: "proposal", Pool: "dev"})
	_, err = c.waitAdd(ctx, scope{admin: true, actor: "admin"}, rpc.WaitAddParams{ID: tk.ID, Reason: "approval", Conds: []domain.WaitCond{{Type: domain.WaitLabel, Repo: "acme/app", Issue: 56, Label: "target"}}})
	require.NoError(t, err)
	prs.issues["acme/app#56"] = string(rec["issue_proposed"])
	c.pollWaits(ctx, prs, threads)
	got, err := c.store.Get(ctx, tk.ID)
	require.NoError(t, err)
	require.NotNil(t, waitOf(got), "still proposed")
	prs.mu.Lock()
	prs.issues["acme/app#56"] = string(rec["issue_target"])
	prs.mu.Unlock()
	c.pollWaits(ctx, prs, threads)
	got, err = c.store.Get(ctx, tk.ID)
	require.NoError(t, err)
	assert.Nil(t, waitOf(got), "labeled target")

	is, err := github.ParseIssue(rec["issue_closed"])
	require.NoError(t, err)
	assert.Equal(t, "closed", is.State)
	require.Error(t, (&domain.Wait{Reason: "x", Conds: []domain.WaitCond{{Type: domain.WaitLabel, Repo: "acme/app"}}}).Validate(), "issue and label required")
}

// TestSendWakesRunner: a message for a session ends its runner's idle
// wait at once instead of at the next poll (#603).
func TestSendWakesRunner(t *testing.T) {
	t.Parallel()
	c, _, _ := subController(t)
	sess := mkSession(t, c)
	r := &runner{restartWake: make(chan struct{}, 1)}
	c.runners[sess.ID] = r
	_, err := c.sessionSend(t.Context(), scope{admin: true, actor: "desk:alice"}, rpc.SessionSendParams{ID: sess.ID, Text: "hi"})
	require.NoError(t, err)
	select {
	case <-r.restartWake:
	default:
		t.Fatal("runner not woken")
	}
}

// propLinear is a fake Linear holding a proposal JOB-1 with sub-issues
// JOB-2 (Backlog), JOB-3 (Done) and JOB-4 (Backlog). Issue ids equal keys.
type propLinear struct {
	mu       sync.Mutex
	state    map[string]string
	labels   map[string][]string
	comments map[string][]string
}

var propStates = []map[string]any{
	{"id": "s-backlog", "name": "Backlog", "type": "backlog"},
	{"id": "s-todo", "name": "Todo", "type": "unstarted"},
	{"id": "s-done", "name": "Done", "type": "completed"},
	{"id": "s-canceled", "name": "Canceled", "type": "canceled"},
}

func stateType(name string) string {
	for _, s := range propStates {
		if s["name"] == name {
			return s["type"].(string)
		}
	}
	return ""
}

func (f *propLinear) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		f.mu.Lock()
		defer f.mu.Unlock()
		out := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
		id, _ := q.Variables["id"].(string)
		ref := func(k string) map[string]any {
			return map[string]any{"identifier": k, "title": k, "state": map[string]any{"name": f.state[k], "type": stateType(f.state[k])}}
		}
		switch {
		case strings.Contains(q.Query, "commentCreate"):
			in, _ := q.Variables["input"].(map[string]any)
			iid, _ := in["issueId"].(string)
			body, _ := in["body"].(string)
			f.comments[iid] = append(f.comments[iid], body)
			out(map[string]any{"commentCreate": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueUpdate"):
			in, _ := q.Variables["input"].(map[string]any)
			for _, s := range propStates {
				if s["id"] == in["stateId"] {
					f.state[id] = s["name"].(string)
				}
			}
			out(map[string]any{"issueUpdate": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueAddLabel"):
			l := strings.TrimPrefix(q.Variables["labelId"].(string), "lab-")
			if !slices.Contains(f.labels[id], l) {
				f.labels[id] = append(f.labels[id], l)
			}
			out(map[string]any{"issueAddLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueRemoveLabel"):
			l := strings.TrimPrefix(q.Variables["labelId"].(string), "lab-")
			f.labels[id] = slices.DeleteFunc(f.labels[id], func(s string) bool { return s == l })
			out(map[string]any{"issueRemoveLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueLabels("):
			out(map[string]any{"issueLabels": map[string]any{"nodes": []any{map[string]any{"id": "lab-" + q.Variables["name"].(string), "team": nil}}}})
		case strings.Contains(q.Query, "states(first"):
			out(map[string]any{"team": map[string]any{"states": map[string]any{"nodes": propStates, "pageInfo": map[string]any{"hasNextPage": false}}}})
		case strings.Contains(q.Query, "labels { nodes { id name } }"):
			var ns []any
			for _, l := range f.labels[id] {
				ns = append(ns, map[string]any{"id": "lab-" + l, "name": l})
			}
			out(map[string]any{"issue": map[string]any{"id": id, "labels": map[string]any{"nodes": ns}}})
		case strings.Contains(q.Query, "children("):
			var ch []any
			if id == "JOB-1" {
				ch = []any{ref("JOB-2"), ref("JOB-3"), ref("JOB-4")}
			}
			out(map[string]any{"issue": map[string]any{
				"id": id, "identifier": id, "title": id, "state": map[string]any{"name": f.state[id]}, "team": map[string]any{"id": "t", "key": "JOB"},
				"labels": map[string]any{"nodes": []any{}}, "children": map[string]any{"nodes": ch},
				"relations": map[string]any{"nodes": []any{}}, "inverseRelations": map[string]any{"nodes": []any{}}, "comments": map[string]any{"nodes": []any{}},
			}})
		default:
			out(map[string]any{"issue": map[string]any{"id": id, "identifier": id, "title": id, "state": map[string]any{"name": f.state[id]}, "team": map[string]any{"id": "t", "key": "JOB"}, "comments": map[string]any{"nodes": []any{}}}})
		}
	}
}

func propController(t *testing.T) (*Controller, *propLinear) {
	t.Helper()
	c, _, _ := subController(t)
	tokFile := filepath.Join(t.TempDir(), "tok")
	require.NoError(t, os.WriteFile(tokFile, []byte("lin_api_x\n"), 0o600))
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"JOB"}}}
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	c.minter = identity.NewMinter()
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	f := &propLinear{
		state:    map[string]string{"JOB-1": "Backlog", "JOB-2": "Backlog", "JOB-3": "Done", "JOB-4": "Backlog"},
		labels:   map[string][]string{"JOB-1": {proposedLabel}},
		comments: map[string][]string{},
	}
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	c.linearURL = srv.URL
	return c, f
}

// TestDecisionApproveLinear (JOB-17): approving a Linear proposal
// relabels it proposed -> target and moves its open sub-issues to Todo.
func TestDecisionApproveLinear(t *testing.T) {
	t.Parallel()
	c, f := propController(t)
	d := mkTicket(t, c, store.NewTicket{Title: "Proposed target: v1 (JOB-1)", Pool: "dev", Labels: []string{proposedLabel}, Meta: json.RawMessage(`{"github":{"repo":"acme/app"},"linear":{"issue":"JOB-1"}}`)})
	out, err := c.decisionResolve(t.Context(), scope{admin: true, actor: "desk:alice"}, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionApprove})
	require.NoError(t, err)
	assert.Equal(t, "approved", out.(rpc.DecisionResolveResult).Ticket.Resolution)
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, []string{targetLabel}, f.labels["JOB-1"])
	assert.Equal(t, map[string]string{"JOB-1": "Backlog", "JOB-2": "Todo", "JOB-3": "Done", "JOB-4": "Todo"}, f.state)
	assert.Equal(t, []string{"Approved as target by desk:alice."}, f.comments["JOB-1"])
}

// TestDecisionRejectLinear: rejecting cancels the proposal issue.
func TestDecisionRejectLinear(t *testing.T) {
	t.Parallel()
	c, f := propController(t)
	d := mkTicket(t, c, store.NewTicket{Title: "Proposed target: v1 (JOB-1)", Pool: "dev", Labels: []string{proposedLabel}, Meta: json.RawMessage(`{"linear":{"issue":"JOB-1"}}`)})
	_, err := c.decisionResolve(t.Context(), scope{admin: true, actor: "bob"}, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionReject})
	require.NoError(t, err)
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, "Canceled", f.state["JOB-1"])
	assert.Equal(t, "Backlog", f.state["JOB-2"])
	assert.Equal(t, []string{"Rejected by bob."}, f.comments["JOB-1"])
}

func TestContainsKey(t *testing.T) {
	t.Parallel()
	assert.True(t, containsKey("waiting on job-1 approval", "JOB-1"))
	assert.False(t, containsKey("waiting on JOB-12", "JOB-1"))
	assert.True(t, containsKey("JOB-12 and JOB-1", "JOB-1"))
}
