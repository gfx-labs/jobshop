package control

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/azdo"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type fakeAzDOServer struct {
	mu       sync.Mutex
	url      string
	items    map[int]map[string]any
	rels     map[int][]azdo.Relation
	comments map[int][]map[string]any
	nextID   int
}

func newFakeAzDOServer(t *testing.T) *fakeAzDOServer {
	t.Helper()
	f := &fakeAzDOServer{
		items:    map[int]map[string]any{},
		rels:     map[int][]azdo.Relation{},
		comments: map[int][]map[string]any{},
		nextID:   100,
	}
	ts := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(ts.Close)
	f.url = ts.URL
	return f
}

func (f *fakeAzDOServer) putItem(id int, fields map[string]any, rels ...azdo.Relation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := fields["System.TeamProject"]; !ok {
		fields["System.TeamProject"] = "Alpha"
	}
	if _, ok := fields["System.WorkItemType"]; !ok {
		fields["System.WorkItemType"] = "User Story"
	}
	f.items[id] = fields
	if len(rels) > 0 {
		f.rels[id] = rels
	}
}

func (f *fakeAzDOServer) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")

	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/_apis/connectionData":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"authenticatedUser": map[string]any{
				"id":                  "bot-uid",
				"providerDisplayName": "Jobshop AzDO Bot",
			},
		})

	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/states"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"value": []map[string]string{
				{"name": "New", "category": "Proposed"},
				{"name": "Ready", "category": "Proposed"},
				{"name": "Active", "category": "InProgress"},
				{"name": "Closed", "category": "Completed"},
				{"name": "Removed", "category": "Removed"},
			},
		})

	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/_apis/wit/wiql"):
		var ids []map[string]int
		for id := range f.items {
			ids = append(ids, map[string]int{"id": id})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"workItems": ids})

	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/_apis/wit/workitemsbatch"):
		var req struct {
			IDs []int `json:"ids"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var out []map[string]any
		for _, id := range req.IDs {
			if fields, ok := f.items[id]; ok {
				out = append(out, map[string]any{
					"id":     id,
					"fields": fields,
					"_links": map[string]any{"html": map[string]any{"href": f.url + "/Alpha/_workitems/edit/" + strconv.Itoa(id)}},
				})
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"value": out})

	case strings.Contains(r.URL.Path, "/_apis/wit/workitems/") && strings.HasSuffix(r.URL.Path, "/comments"):
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		id, _ := strconv.Atoi(parts[len(parts)-2])
		if r.Method == http.MethodGet {
			_ = json.NewEncoder(w).Encode(map[string]any{"comments": f.comments[id]})
			return
		}
		if r.Method == http.MethodPost {
			var body struct {
				Text string `json:"text"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			cid := len(f.comments[id]) + 1
			cm := map[string]any{
				"id":          cid,
				"text":        body.Text,
				"url":         f.url + "/Alpha/_workitems/edit/" + strconv.Itoa(id) + "#" + strconv.Itoa(cid),
				"createdBy":   map[string]any{"id": "bot-uid", "displayName": "Jobshop AzDO Bot"},
				"createdDate": time.Date(2026, 12, 22, 18, 30, 0, 0, time.UTC),
			}
			f.comments[id] = append(f.comments[id], cm)
			_ = json.NewEncoder(w).Encode(cm)
			return
		}

	case strings.Contains(r.URL.Path, "/_apis/wit/workitems/"):
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		id, _ := strconv.Atoi(parts[len(parts)-1])
		fields, ok := f.items[id]
		if !ok {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if r.Method == http.MethodPatch {
			var ops []azdo.PatchOp
			_ = json.NewDecoder(r.Body).Decode(&ops)
			for _, op := range ops {
				if field, ok := strings.CutPrefix(op.Path, "/fields/"); ok {
					fields[field] = op.Value
				}
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":        id,
			"fields":    fields,
			"relations": f.rels[id],
			"_links":    map[string]any{"html": map[string]any{"href": f.url + "/Alpha/_workitems/edit/" + strconv.Itoa(id)}},
		})

	default:
		http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
	}
}

func TestAzDOTrackerAdapterIdentityAndDecisions(t *testing.T) {
	fake := newFakeAzDOServer(t)
	fake.putItem(42, map[string]any{
		"System.Title":       "Implement Boards tracker",
		"System.Description": "Wire Azure Boards",
		"System.State":       "New",
		"System.Tags":        "proposed; backend",
		"System.ChangedDate": "2026-12-22T17:00:00Z",
	}, azdo.Relation{Rel: azdo.RelChild, URL: fake.url + "/Alpha/_apis/wit/workItems/43"})
	fake.putItem(43, map[string]any{
		"System.Title":       "Child step",
		"System.State":       "New",
		"System.ChangedDate": "2026-12-22T17:00:00Z",
	})
	fake.putItem(44, map[string]any{
		"System.Title":       "Rejected proposal",
		"System.State":       "New",
		"System.Tags":        "proposed",
		"System.ChangedDate": "2026-12-22T17:00:00Z",
	})
	fake.comments[42] = []map[string]any{
		{
			"id":          1,
			"text":        "Human comment",
			"createdBy":   map[string]any{"id": "human-1", "displayName": "Alice", "uniqueName": "alice@example.com"},
			"createdDate": "2026-12-22T18:00:00Z",
		},
		{
			"id":          2,
			"text":        "Own bot comment",
			"createdBy":   map[string]any{"id": "bot-uid", "displayName": "Jobshop AzDO Bot"},
			"createdDate": "2026-12-22T18:05:00Z",
		},
	}

	dir := t.TempDir()
	patFile := filepath.Join(dir, "azdo.pat")
	require.NoError(t, os.WriteFile(patFile, []byte("test-pat\n"), 0o600))

	cfg, err := config.Parse([]byte(`
default_project: p
projects:
  p: {prefix: p, identities: [boards]}
agents:
  a: {command: fake}
pools:
  dev: {agent: a, dir: /tmp}
identities:
  boards:
    kind: azdo
    organization: myorg
    projects: [Alpha]
    token_file: ` + patFile + `
    api_url: ` + fake.url + `
workflows:
  azdo-work:
    tracker: azdo
    azdo_project: myorg/Alpha
    vars: [issue]
    issue: issue
    steps:
      - id: work
        title: "Work {{.issue}}"
        pool: dev
        prompt: "Do {{.issue}}"
triggers:
  azdo-intake:
    when:
      scan:
        - signal: azdo_issue_no_run
          project: myorg/Alpha
          states: "Ready"
          skip_labels: "blocked"
          start: azdo-work
    run:
      workflow: azdo-work
      vars: {issue: "{{.subject}}"}
`))
	require.NoError(t, err)

	c, _, _ := scanController(t)
	c.metrics = testMetrics(t)
	c.minter = identity.NewMinter()
	installConfig(t, c, cfg)

	// 1. identity.check verifies Viewer via connectionData.
	chkAny, err := c.identityCheck(t.Context(), scope{admin: true}, rpc.IdentityParams{Target: "myorg/Alpha"})
	require.NoError(t, err)
	chk := chkAny.(rpc.IdentityCheckResult)
	assert.Equal(t, "boards", chk.Identity)
	assert.Equal(t, "Jobshop AzDO Bot", chk.Viewer)

	// 2. issuetracker.Writer("azdo") reads, lists, and detects self comments.
	w, ok := c.trackers().Writer("azdo")
	require.True(t, ok)
	ref := domain.IssueRef{Provider: "azdo", Scope: "myorg/Alpha", Key: "42"}
	is, err := w.GetIssue(t.Context(), ref)
	require.NoError(t, err)
	assert.Equal(t, "Implement Boards tracker", is.Title)
	assert.Equal(t, issuetracker.CategoryUnstarted, is.Category)
	require.Len(t, is.Children, 1)
	assert.Equal(t, "43", is.Children[0].Ref.Key)
	require.Len(t, is.Comments, 2)
	assert.False(t, is.Comments[0].Self)
	assert.True(t, is.Comments[1].Self)

	// 3. decisionResolve approves proposal: swaps proposed->target, moves child 43 to Ready, comments.
	propMeta, err := json.Marshal(map[string]any{domain.MetaIssue: ref})
	require.NoError(t, err)
	prop, err := store.Create(t.Context(), c.store, "planner", store.NewTicket{
		Project: "p", Kind: domain.KindTask, Title: "Proposal #42",
		Labels: []string{attention.ProposedLabel}, Meta: propMeta,
	})
	require.NoError(t, err)
	_, err = c.decisionResolve(t.Context(), scope{admin: true, actor: "desk:eddy"}, rpc.DecisionResolveParams{
		ID: prop.ID, Action: rpc.DecisionApprove, Note: "ship it",
	})
	require.NoError(t, err)
	assert.Contains(t, fake.items[42]["System.Tags"], "target")
	assert.NotContains(t, fake.items[42]["System.Tags"], "proposed")
	assert.Equal(t, "Ready", fake.items[43]["System.State"])

	// 4. decisionResolve rejects proposal #44 -> moves to Removed and comments.
	rejMeta, err := json.Marshal(map[string]any{domain.MetaIssue: domain.IssueRef{Provider: "azdo", Scope: "myorg/Alpha", Key: "44"}})
	require.NoError(t, err)
	rej, err := store.Create(t.Context(), c.store, "planner", store.NewTicket{
		Project: "p", Kind: domain.KindTask, Title: "Proposal #44",
		Labels: []string{attention.ProposedLabel}, Meta: rejMeta,
	})
	require.NoError(t, err)
	_, err = c.decisionResolve(t.Context(), scope{admin: true, actor: "desk:eddy"}, rpc.DecisionResolveParams{
		ID: rej.ID, Action: rpc.DecisionReject,
	})
	require.NoError(t, err)
	assert.Equal(t, "Removed", fake.items[44]["System.State"])

	// 5. runStart on tracker: azdo sets meta.issue, titles from work item, and enforces eligibility gate.
	resAny, err := c.runStart(t.Context(), scope{admin: true, actor: "test"}, rpc.RunStartParams{
		Workflow: "azdo-work", Vars: map[string]string{"issue": "43"}, Key: "azdo-43",
	})
	require.NoError(t, err)
	rr := resAny.(rpc.RunResult)
	assert.Equal(t, "Child step", rr.Run.Title)
	gotRef, hasRef := domain.TicketIssueRef(rr.Run.Meta)
	require.True(t, hasRef)
	assert.Equal(t, "azdo:myorg/Alpha#43", gotRef.CanonicalKey())

	// Starting a second run under another key for #43 is refused by the eligibility gate.
	_, err = c.runStart(t.Context(), scope{admin: true, actor: "test"}, rpc.RunStartParams{
		Workflow: "azdo-work", Vars: map[string]string{"issue": "43"}, Key: "other-key",
	})
	require.ErrorContains(t, err, "not eligible")

	// Starting a run for rejected/removed #44 is refused by the eligibility gate.
	_, err = c.runStart(t.Context(), scope{admin: true, actor: "test"}, rpc.RunStartParams{
		Workflow: "azdo-work", Vars: map[string]string{"issue": "44"}, Key: "azdo-44",
	})
	require.ErrorContains(t, err, "not eligible")

	// 6. azdo_issue_no_run scan signal finds #42 (open, no run) and skips #43 (open run) & #44 (Removed).
	c.runTriggers(t.Context(), cfg)
	run42, err := store.OpenRun(t.Context(), c.store, "azdo-work", "azdo-42")
	require.NoError(t, err)
	assert.Equal(t, "Implement Boards tracker", run42.Title)
}
