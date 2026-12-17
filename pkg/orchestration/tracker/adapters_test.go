package tracker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func TestLinearTrackerAdapter(t *testing.T) {
	t.Parallel()
	h, f := propHarness(t)

	// Extend propLinear's fixture with a custom server that also returns blockers,
	// labels, comments, and list results.
	created := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		out := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
		switch {
		case strings.Contains(q.Query, "children("):
			out(map[string]any{"issue": map[string]any{
				"id": "id-1", "identifier": "JOB-1", "title": "Main task", "description": "desc",
				"url":   "https://linear.app/acme/issue/JOB-1",
				"state": map[string]any{"id": "s-1", "name": "In Progress", "type": "started"},
				"team":  map[string]any{"id": "t", "key": "JOB"},
				"labels": map[string]any{"nodes": []any{
					map[string]any{"name": "backend"},
					map[string]any{"name": "proposed"},
				}},
				"children": map[string]any{"nodes": []any{
					map[string]any{"identifier": "JOB-2", "title": "Sub 1", "state": map[string]any{"name": "Backlog", "type": "backlog"}},
					map[string]any{"identifier": "JOB-3", "title": "Sub 2", "state": map[string]any{"name": "Done", "type": "completed"}},
				}},
				"relations": map[string]any{"nodes": []any{}},
				"inverseRelations": map[string]any{"nodes": []any{
					map[string]any{"type": "blocks", "issue": map[string]any{"identifier": "JOB-9", "title": "Dep", "state": map[string]any{"name": "Todo", "type": "unstarted"}}},
				}},
				"comments": map[string]any{"nodes": []any{
					map[string]any{
						"id": "c1", "body": "looks good", "url": "https://linear.app/c1",
						"createdAt": created.Format(time.RFC3339),
						"user":      map[string]any{"id": "u1", "name": "Alice Smith", "displayName": "alice", "email": "a@example.com"},
					},
				}},
			}})
		case strings.Contains(q.Query, "issues(filter:"):
			out(map[string]any{"issues": map[string]any{
				"nodes": []any{
					map[string]any{
						"identifier": "JOB-1", "title": "Main task", "url": "https://linear.app/acme/issue/JOB-1",
						"updatedAt": created.Format(time.RFC3339),
						"state":     map[string]any{"id": "s-1", "name": "Todo", "type": "unstarted"},
						"labels":    map[string]any{"nodes": []any{map[string]any{"name": "ready"}}},
					},
					map[string]any{
						"identifier": "JOB-2", "title": "Skipped", "url": "https://linear.app/acme/issue/JOB-2",
						"updatedAt": created.Format(time.RFC3339),
						"state":     map[string]any{"id": "s-1", "name": "Todo", "type": "unstarted"},
						"labels":    map[string]any{"nodes": []any{map[string]any{"name": "wip"}}},
					},
				},
				"pageInfo": map[string]any{"hasNextPage": false},
			}})
		default:
			r.Body = io.NopCloser(bytes.NewReader(b))
			f.handler(t)(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	h.linearURL = srv.URL

	w, ok := h.svc.Trackers().Writer("linear")
	require.True(t, ok, "linear adapter must implement Writer")
	assert.Equal(t, "linear", w.Name())

	ref := domain.IssueRef{Provider: "linear", Scope: "acme", Key: "JOB-1"}
	is, err := w.GetIssue(t.Context(), ref)
	require.NoError(t, err)
	assert.Equal(t, "JOB-1", is.Ref.Key)
	assert.Equal(t, "https://linear.app/acme/issue/JOB-1", is.Ref.URL)
	assert.Equal(t, "In Progress", is.State)
	assert.Equal(t, issuetracker.CategoryStarted, is.Category)
	assert.True(t, is.Open())
	assert.Equal(t, []string{"backend", "proposed"}, is.Labels)
	require.Len(t, is.Blockers, 1)
	assert.Equal(t, "JOB-9", is.Blockers[0].Ref.Key)
	assert.True(t, is.Blockers[0].Open())
	require.Len(t, is.Children, 2)
	assert.True(t, is.Children[0].Open())
	assert.False(t, is.Children[1].Open())
	require.Len(t, is.Comments, 1)
	assert.Equal(t, "alice (Alice Smith)", is.Comments[0].Display())

	listed, err := w.ListIssues(t.Context(), issuetracker.Query{Scope: "JOB", States: []string{"Todo"}, SkipLabels: []string{"wip"}})
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Equal(t, "JOB-1", listed[0].Ref.Key)

	// Writer mutations delegate through propLinear.
	require.NoError(t, w.AddLabel(t.Context(), ref, "target"))
	require.NoError(t, w.RemoveLabel(t.Context(), ref, "proposed"))
	canceled, err := w.CanceledState(t.Context(), ref)
	require.NoError(t, err)
	assert.Equal(t, "Canceled", canceled)
	require.NoError(t, w.SetState(t.Context(), ref, canceled))
	_, err = w.AddComment(t.Context(), ref, "closing note")
	require.NoError(t, err)

	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, []string{"target"}, f.labels["JOB-1"])
	assert.Equal(t, "Canceled", f.state["JOB-1"])
	assert.Equal(t, []string{"closing note"}, f.comments["JOB-1"])
}

func TestGitHubIssueTrackerAdapter(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var calls []ghCall
	t1 := time.Date(2026, 11, 10, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Hour)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		mu.Lock()
		calls = append(calls, ghCall{r.Method, r.URL.Path, body})
		mu.Unlock()

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/app/issues/56":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"number": 56,
				"state":  "open",
				"labels": []any{map[string]any{"name": "proposed"}, map[string]any{"name": "bug"}},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/app/issues":
			_ = json.NewEncoder(w).Encode([]any{
				map[string]any{
					"number": 56, "title": "Fix bug", "body": "details",
					"html_url": "https://github.com/acme/app/issues/56", "state": "open",
					"updated_at": t2.Format(time.RFC3339),
					"labels":     []any{map[string]any{"name": "target"}},
				},
				map[string]any{
					"number": 57, "title": "PR item", "state": "open",
					"pull_request": map[string]any{"url": "https://api.github.com/repos/acme/app/pulls/57"},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/repos/acme/app/issues/56/comments":
			_ = json.NewEncoder(w).Encode([]any{
				map[string]any{
					"id": 10, "body": "old", "html_url": "https://github.com/acme/app/issues/56#issuecomment-10",
					"updated_at": t1.Format(time.RFC3339), "user": map[string]any{"login": "alice", "type": "User"},
				},
				map[string]any{
					"id": 11, "body": "new reply", "html_url": "https://github.com/acme/app/issues/56#issuecomment-11",
					"updated_at": t2.Format(time.RFC3339), "user": map[string]any{"login": "bob", "type": "User"},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/issues/56/comments":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99, "html_url": "https://github.com/acme/app/issues/56#issuecomment-99"})
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/issues/56/labels":
			_ = json.NewEncoder(w).Encode([]any{map[string]any{"name": "target"}})
		case r.Method == http.MethodDelete && r.URL.Path == "/repos/acme/app/issues/56/labels/proposed":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/repos/acme/app/issues/56/labels/missing":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Label does not exist"}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/repos/acme/app/issues/56":
			_ = json.NewEncoder(w).Encode(map[string]any{"number": 56, "state": body["state"]})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	pat := filepath.Join(t.TempDir(), "pat")
	testutil.WriteText(t, pat, "ghp_x\n")
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Identities: map[string]config.Identity{
			"me": {Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"acme/*"}, APIURL: srv.URL},
		},
	}
	h := newTrackerHarness(t, cfg)

	w, ok := h.svc.Trackers().Writer("github")
	require.True(t, ok, "github adapter must implement Writer")
	assert.Equal(t, "github", w.Name())

	ref := domain.IssueRef{Provider: "github", Scope: "acme/app", Key: "56"}
	is, err := w.GetIssue(t.Context(), ref)
	require.NoError(t, err)
	assert.Equal(t, "open", is.State)
	assert.Equal(t, issuetracker.CategoryUnstarted, is.Category)
	assert.True(t, is.Open())
	assert.Equal(t, []string{"proposed", "bug"}, is.Labels)

	listed, err := w.ListIssues(t.Context(), issuetracker.Query{Scope: "acme/app", Labels: []string{"target"}})
	require.NoError(t, err)
	require.Len(t, listed, 1, "PRs must be filtered out of ListIssues")
	assert.Equal(t, "56", listed[0].Ref.Key)

	cms, err := w.Comments(t.Context(), ref, t1)
	require.NoError(t, err)
	require.Len(t, cms, 1)
	assert.Equal(t, "bob", cms[0].Author)
	assert.Equal(t, "new reply", cms[0].Body)

	rec, err := w.AddComment(t.Context(), ref, "approved")
	require.NoError(t, err)
	assert.Equal(t, "99", rec.ID)
	assert.Equal(t, "https://github.com/acme/app/issues/56#issuecomment-99", rec.URL)

	require.NoError(t, w.AddLabel(t.Context(), ref, "target"))
	require.NoError(t, w.RemoveLabel(t.Context(), ref, "proposed"))
	require.NoError(t, w.RemoveLabel(t.Context(), ref, "missing"), "404 on missing label is a no-op")

	canceled, err := w.CanceledState(t.Context(), ref)
	require.NoError(t, err)
	assert.Equal(t, "closed", canceled)
	require.NoError(t, w.SetState(t.Context(), ref, canceled))
	require.NoError(t, w.SetState(t.Context(), ref, "open"))

	mu.Lock()
	defer mu.Unlock()
	var patches []map[string]any
	for _, c := range calls {
		if c.Method == http.MethodPatch {
			patches = append(patches, c.Body)
		}
	}
	assert.Equal(t, []map[string]any{{"state": "closed"}, {"state": "open"}}, patches)
}

type fakeCustomWriter struct {
	mu       sync.Mutex
	name     string
	issues   map[string]issuetracker.Issue
	comments map[string][]string
}

func (f *fakeCustomWriter) Name() string { return f.name }

func (f *fakeCustomWriter) GetIssue(_ context.Context, ref domain.IssueRef) (issuetracker.Issue, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.issues[ref.CanonicalKey()], nil
}

func (f *fakeCustomWriter) ListIssues(context.Context, issuetracker.Query) ([]issuetracker.Issue, error) {
	return nil, nil
}

func (f *fakeCustomWriter) Comments(context.Context, domain.IssueRef, time.Time) ([]issuetracker.Comment, error) {
	return nil, nil
}

func (f *fakeCustomWriter) AddComment(_ context.Context, ref domain.IssueRef, body string) (issuetracker.CommentReceipt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := ref.CanonicalKey()
	f.comments[k] = append(f.comments[k], body)
	return issuetracker.CommentReceipt{ID: "cm-1"}, nil
}

func (f *fakeCustomWriter) AddLabel(_ context.Context, ref domain.IssueRef, label string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := ref.CanonicalKey()
	is := f.issues[k]
	if !is.HasLabel(label) {
		is.Labels = append(is.Labels, label)
	}
	f.issues[k] = is
	return nil
}

func (f *fakeCustomWriter) RemoveLabel(_ context.Context, ref domain.IssueRef, label string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := ref.CanonicalKey()
	is := f.issues[k]
	is.Labels = slices.DeleteFunc(is.Labels, func(l string) bool { return strings.EqualFold(l, label) })
	f.issues[k] = is
	return nil
}

func (f *fakeCustomWriter) SetState(_ context.Context, ref domain.IssueRef, state string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := ref.CanonicalKey()
	is := f.issues[k]
	is.State = state
	if strings.EqualFold(state, "Won't Do") {
		is.Category = issuetracker.CategoryCanceled
	}
	f.issues[k] = is
	return nil
}

func (f *fakeCustomWriter) CanceledState(context.Context, domain.IssueRef) (string, error) {
	return "Won't Do", nil
}

func TestApproveAndRejectCustomTracker(t *testing.T) {
	t.Parallel()
	jira := &fakeCustomWriter{
		name:     "jira",
		comments: map[string][]string{},
		issues: map[string]issuetracker.Issue{
			"jira:PROJ-1": {
				Ref:      domain.IssueRef{Provider: "jira", Key: "PROJ-1"},
				State:    "Backlog",
				Category: issuetracker.CategoryUnstarted,
				Labels:   []string{attention.ProposedLabel},
				Children: []issuetracker.Child{
					{Ref: domain.IssueRef{Provider: "jira", Key: "PROJ-2"}, State: "Backlog", Category: issuetracker.CategoryUnstarted},
					{Ref: domain.IssueRef{Provider: "jira", Key: "PROJ-3"}, State: "Done", Category: issuetracker.CategoryCompleted},
					{Ref: domain.IssueRef{Provider: "jira", Key: "PROJ-4"}, State: "Ready", Category: issuetracker.CategoryUnstarted},
				},
			},
			"jira:PROJ-2": {Ref: domain.IssueRef{Provider: "jira", Key: "PROJ-2"}, State: "Backlog", Category: issuetracker.CategoryUnstarted},
			"jira:PROJ-3": {Ref: domain.IssueRef{Provider: "jira", Key: "PROJ-3"}, State: "Done", Category: issuetracker.CategoryCompleted},
			"jira:PROJ-4": {Ref: domain.IssueRef{Provider: "jira", Key: "PROJ-4"}, State: "Ready", Category: issuetracker.CategoryUnstarted},
			"jira:PROJ-9": {Ref: domain.IssueRef{Provider: "jira", Key: "PROJ-9"}, State: "Backlog", Category: issuetracker.CategoryUnstarted},
		},
	}

	// Register via ExtraTrackers in Dependencies.
	h := newTrackerHarness(t, nil)
	svc := tracker.New(tracker.Dependencies{
		Root:          config.Root{Dir: h.dir},
		Host:          triggerHost{h: h},
		ExtraTrackers: []issuetracker.Tracker{jira},
	})
	assert.Contains(t, svc.Trackers().Names(), "jira")

	// Also verify RegisterTracker on the harness service.
	h.svc.RegisterTracker(jira)

	ref := domain.IssueRef{Provider: "jira", Key: "PROJ-1"}
	require.NoError(t, h.svc.ApproveIssue(t.Context(), ref, "Ready", "Approved in Jira."))

	assert.Equal(t, []string{attention.TargetLabel}, jira.issues["jira:PROJ-1"].Labels)
	assert.Equal(t, "Ready", jira.issues["jira:PROJ-2"].State, "open child moved to intake state")
	assert.Equal(t, "Done", jira.issues["jira:PROJ-3"].State, "completed child untouched")
	assert.Equal(t, "Ready", jira.issues["jira:PROJ-4"].State, "child already in intake state untouched")
	assert.Equal(t, []string{"Approved in Jira."}, jira.comments["jira:PROJ-1"])

	rejectRef := domain.IssueRef{Provider: "jira", Key: "PROJ-9"}
	require.NoError(t, h.svc.RejectIssue(t.Context(), rejectRef, "Out of scope."))
	assert.Equal(t, "Won't Do", jira.issues["jira:PROJ-9"].State)
	assert.Equal(t, []string{"Out of scope."}, jira.comments["jira:PROJ-9"])

	// Unregistered provider returns an error.
	err := h.svc.ApproveIssue(t.Context(), domain.IssueRef{Provider: "unknown", Key: "X-1"}, "", "hi")
	require.ErrorContains(t, err, `no writable issue tracker registered for "unknown"`)
}
