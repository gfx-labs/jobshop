package tracker_test

import (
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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type ghCall struct {
	Method, Path string
	Body         map[string]any
}

// decisionGitHub serves testdata/github_decision.json (responses recorded
// from acphost#56) and records each call.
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

func decisionHarness(t *testing.T) (*trackerHarness, func() []ghCall) {
	t.Helper()
	srv, calls := decisionGitHub(t)
	pat := filepath.Join(t.TempDir(), "pat")
	testutil.WriteText(t, pat, "ghp_x\n")
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Identities: map[string]config.Identity{
			"me": {Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"acme/*"}, APIURL: srv.URL},
		},
	}
	return newTrackerHarness(t, cfg), calls
}

func TestDecisionGitHubApprove(t *testing.T) {
	t.Parallel()
	h, calls := decisionHarness(t)
	tk := domain.Ticket{
		ID: "js-1", Status: domain.StatusOpen, Labels: []string{attention.ProposedLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/app","issue":56}}`),
	}
	dec, err := attention.PlanDecision(tk, rpc.DecisionResolveParams{ID: tk.ID, Action: rpc.DecisionApprove, Note: "go"}, "desk:alice", github.RefNumber)
	require.NoError(t, err)
	for _, ch := range dec.GitHubChanges() {
		require.NoError(t, h.svc.GitHubWrite(t.Context(), dec.Ref.Repo, ch))
	}
	got := calls()
	require.Len(t, got, 3)
	assert.Equal(t, ghCall{"POST", "/repos/acme/app/issues/56/labels", map[string]any{"labels": []any{"target"}}}, got[0])
	assert.Equal(t, ghCall{"DELETE", "/repos/acme/app/issues/56/labels/proposed", nil}, got[1])
	assert.Equal(t, "POST", got[2].Method)
	assert.Equal(t, "Approved as target by desk:alice.\n\ngo", got[2].Body["body"])
}

func TestDecisionGitHubReject(t *testing.T) {
	t.Parallel()
	h, calls := decisionHarness(t)
	tk := domain.Ticket{
		ID: "js-1", Status: domain.StatusOpen, Labels: []string{attention.ProposedLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/app","issue":56}}`),
	}
	dec, err := attention.PlanDecision(tk, rpc.DecisionResolveParams{ID: tk.ID, Action: rpc.DecisionReject}, "desk:alice", github.RefNumber)
	require.NoError(t, err)
	for _, ch := range dec.GitHubChanges() {
		require.NoError(t, h.svc.GitHubWrite(t.Context(), dec.Ref.Repo, ch))
	}
	got := calls()
	require.Len(t, got, 2)
	assert.Equal(t, "/repos/acme/app/issues/56/comments", got[0].Path)
	assert.Equal(t, ghCall{"PATCH", "/repos/acme/app/issues/56", map[string]any{"state": "closed", "state_reason": "not_planned"}}, got[1])
}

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

func propHarness(t *testing.T) (*trackerHarness, *propLinear) {
	t.Helper()
	tokFile := filepath.Join(t.TempDir(), "tok")
	testutil.WriteText(t, tokFile, "lin_api_x\n")
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Identities: map[string]config.Identity{
			"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"JOB"}},
		},
	}
	h := newTrackerHarness(t, cfg)
	f := &propLinear{
		state:    map[string]string{"JOB-1": "Backlog", "JOB-2": "Backlog", "JOB-3": "Done", "JOB-4": "Backlog"},
		labels:   map[string][]string{"JOB-1": {attention.ProposedLabel}},
		comments: map[string][]string{},
	}
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	h.linearURL = srv.URL
	return h, f
}

// TestApproveLinear (JOB-17): approving a Linear proposal relabels it
// proposed -> target and moves its open sub-issues to Todo.
func TestApproveLinear(t *testing.T) {
	t.Parallel()
	h, f := propHarness(t)
	require.NoError(t, h.svc.ApproveLinear(t.Context(), "JOB-1", "Approved as target by desk:alice."))
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, []string{attention.TargetLabel}, f.labels["JOB-1"])
	assert.Equal(t, map[string]string{"JOB-1": "Backlog", "JOB-2": "Todo", "JOB-3": "Done", "JOB-4": "Todo"}, f.state)
	assert.Equal(t, []string{"Approved as target by desk:alice."}, f.comments["JOB-1"])
}

// TestRejectLinear: rejecting cancels the proposal issue.
func TestRejectLinear(t *testing.T) {
	t.Parallel()
	h, f := propHarness(t)
	require.NoError(t, h.svc.RejectLinear(t.Context(), "JOB-1", "Rejected by bob."))
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, "Canceled", f.state["JOB-1"])
	assert.Equal(t, "Backlog", f.state["JOB-2"])
	assert.Equal(t, []string{"Rejected by bob."}, f.comments["JOB-1"])
}
