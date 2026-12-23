package azdo_test

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/azdo"
)

func TestHelpers(t *testing.T) {
	org, proj := azdo.ParseScope("myorg/My Project", "fallback")
	assert.Equal(t, "myorg", org)
	assert.Equal(t, "My Project", proj)

	org, proj = azdo.ParseScope("My Project", "fallback")
	assert.Equal(t, "fallback", org)
	assert.Equal(t, "My Project", proj)

	id, err := azdo.ParseID("#42")
	require.NoError(t, err)
	assert.Equal(t, 42, id)
	_, err = azdo.ParseID("ENG-1")
	require.Error(t, err)

	assert.Equal(t, []string{"agent", "backend"}, azdo.SplitTags(" agent ; backend ; AGENT ; "))
	assert.Equal(t, "agent; backend", azdo.JoinTags([]string{"agent", "backend", "Agent"}))
	assert.Equal(t, "O''Brien", azdo.EscapeWIQL("O'Brien"))

	assert.Equal(t, azdo.CategoryUnstarted, azdo.StateCategory("Proposed", "New"))
	assert.Equal(t, azdo.CategoryStarted, azdo.StateCategory("InProgress", "Active"))
	assert.Equal(t, azdo.CategoryStarted, azdo.StateCategory("Resolved", "Resolved"))
	assert.Equal(t, azdo.CategoryCompleted, azdo.StateCategory("Completed", "Closed"))
	assert.Equal(t, azdo.CategoryCanceled, azdo.StateCategory("Removed", "Removed"))
	assert.Equal(t, azdo.CategoryCompleted, azdo.StateCategory("", "Done"))
}

func TestBuildWIQL(t *testing.T) {
	q := azdo.BuildWIQL(azdo.Filter{
		States:        []string{"New", "Ready"},
		WorkItemTypes: []string{"User Story", "Bug"},
		Tags:          []string{"agent", "o'clock"},
		AreaPath:      `Proj\Backend`,
	})
	assert.Contains(t, q, "[System.TeamProject] = @project")
	assert.Contains(t, q, "[System.State] IN ('New', 'Ready')")
	assert.Contains(t, q, "[System.WorkItemType] IN ('User Story', 'Bug')")
	assert.Contains(t, q, "[System.Tags] CONTAINS 'agent'")
	assert.Contains(t, q, "[System.Tags] CONTAINS 'o''clock'")
	assert.Contains(t, q, `[System.AreaPath] UNDER 'Proj\Backend'`)
}

func TestClientWorkItemsCommentsAndMutations(t *testing.T) {
	const pat = "secret-pat-123"
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(":"+pat))
	var patchedOps [][]azdo.PatchOp
	var createdComment string
	var serverURL string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, wantAuth, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/_apis/connectionData":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"authenticatedUser": map[string]any{
					"id":                  "user-self-1",
					"providerDisplayName": "Jobshop Bot",
					"properties":          map[string]any{"Account": map[string]any{"$value": "bot@example.com"}},
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/My Project/_apis/wit/workitemtypes/User Story/states":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]string{
					{"name": "New", "category": "Proposed"},
					{"name": "Active", "category": "InProgress"},
					{"name": "Closed", "category": "Completed"},
					{"name": "Cut", "category": "Removed"},
				},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/My Project/_apis/wit/workitems/42":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":  42,
				"rev": 3,
				"fields": map[string]any{
					"System.TeamProject":  "My Project",
					"System.Title":        "Add boards support",
					"System.Description":  "Support Azure Boards",
					"System.State":        "Active",
					"System.WorkItemType": "User Story",
					"System.Tags":         "agent; backend",
					"System.ChangedDate":  "2026-12-22T18:00:00Z",
				},
				"relations": []map[string]any{
					{"rel": azdo.RelChild, "url": serverURL + "/My%20Project/_apis/wit/workItems/43"},
					{"rel": azdo.RelPredecessor, "url": serverURL + "/My%20Project/_apis/wit/workItems/41"},
				},
				"_links": map[string]any{"html": map[string]any{"href": "https://dev.azure.com/myorg/My%20Project/_workitems/edit/42"}},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/My Project/_apis/wit/workitemsbatch":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{
					{
						"id": 43,
						"fields": map[string]any{
							"System.TeamProject":  "My Project",
							"System.Title":        "Child task",
							"System.State":        "New",
							"System.WorkItemType": "User Story",
						},
					},
					{
						"id": 41,
						"fields": map[string]any{
							"System.TeamProject":  "My Project",
							"System.Title":        "Blocker item",
							"System.State":        "Active",
							"System.WorkItemType": "User Story",
							"System.Tags":         "skip-me",
						},
					},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/My Project/_apis/wit/wiql":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"workItems": []map[string]int{{"id": 43}, {"id": 41}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/My Project/_apis/wit/workitems/42/comments":
			assert.Equal(t, "markdown", r.URL.Query().Get("format"))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"comments": []map[string]any{
					{
						"id":          10,
						"text":        "Looks good!",
						"createdBy":   map[string]any{"id": "u-1", "displayName": "Alice", "uniqueName": "alice@example.com"},
						"createdDate": "2026-12-22T18:10:00Z",
					},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/My Project/_apis/wit/workitems/42/comments":
			var body struct {
				Text string `json:"text"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			createdComment = body.Text
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":          11,
				"text":        body.Text,
				"url":         "https://dev.azure.com/myorg/My%20Project/_workitems/edit/42#11",
				"createdDate": time.Date(2026, 12, 22, 18, 20, 0, 0, time.UTC),
			})

		case r.Method == http.MethodPatch && r.URL.Path == "/My Project/_apis/wit/workitems/42":
			assert.Equal(t, "application/json-patch+json", r.Header.Get("Content-Type"))
			var ops []azdo.PatchOp
			require.NoError(t, json.NewDecoder(r.Body).Decode(&ops))
			patchedOps = append(patchedOps, ops)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 42,
				"fields": map[string]any{
					"System.TeamProject": "My Project",
					"System.Title":       "Add boards support",
					"System.State":       "Closed",
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/My Project/_apis/wit/workitems/$Task":
			assert.Equal(t, "application/json-patch+json", r.Header.Get("Content-Type"))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 99,
				"fields": map[string]any{
					"System.TeamProject":  "My Project",
					"System.Title":        "New task",
					"System.State":        "New",
					"System.WorkItemType": "Task",
				},
			})

		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer ts.Close()
	serverURL = ts.URL

	cl := azdo.New(ts.URL, apicall.Static(pat), "Basic")

	v, err := cl.Viewer(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "Jobshop Bot", v.DisplayName)

	ctxWI, err := cl.GetContext(t.Context(), "My Project", 42)
	require.NoError(t, err)
	assert.Equal(t, "Add boards support", ctxWI.Title)
	assert.Equal(t, azdo.CategoryStarted, ctxWI.Category)
	require.Len(t, ctxWI.Children, 1)
	assert.Equal(t, 43, ctxWI.Children[0].ID)
	assert.Equal(t, azdo.CategoryUnstarted, ctxWI.Children[0].Category)
	require.Len(t, ctxWI.Blockers, 1)
	assert.Equal(t, 41, ctxWI.Blockers[0].ID)
	require.Len(t, ctxWI.Comments, 1)
	assert.Equal(t, "Alice", ctxWI.Comments[0].Author)

	elig := azdo.Eligible(ctxWI, []string{"blocked"}, "")
	assert.False(t, elig.Eligible)
	assert.Contains(t, elig.Reason, "blocked by #41")

	ctxWI.Blockers = nil
	assert.True(t, azdo.Eligible(ctxWI, []string{"blocked"}, "").Eligible)
	assert.False(t, azdo.Eligible(ctxWI, []string{"agent"}, "").Eligible)

	listed, err := cl.QueryWorkItems(t.Context(), "My Project", azdo.Filter{SkipTags: []string{"skip-me"}})
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Equal(t, 43, listed[0].ID)

	cm, err := cl.AddComment(t.Context(), "My Project", 42, "PR opened")
	require.NoError(t, err)
	assert.Equal(t, "11", cm.ID)
	assert.Equal(t, "PR opened", createdComment)

	require.NoError(t, cl.AddTag(t.Context(), "My Project", 42, "target"))
	require.NoError(t, cl.RemoveTag(t.Context(), "My Project", 42, "backend"))
	_, err = cl.SetState(t.Context(), "My Project", 42, "Closed")
	require.NoError(t, err)
	require.Len(t, patchedOps, 3)
	assert.Equal(t, "agent; backend; target", patchedOps[0][0].Value)
	assert.Equal(t, "agent", patchedOps[1][0].Value)
	assert.Equal(t, "Closed", patchedOps[2][0].Value)

	canceled, err := cl.CanceledState(t.Context(), "My Project", 42)
	require.NoError(t, err)
	assert.Equal(t, "Cut", canceled)

	created, err := cl.CreateWorkItem(t.Context(), "My Project", azdo.CreateRequest{
		WorkItemType: "Task",
		Title:        "New task",
		ParentID:     42,
	})
	require.NoError(t, err)
	assert.Equal(t, 99, created.ID)
}

func TestBearerAuth(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer entra-tok", r.Header.Get("Authorization"))
		_ = json.NewEncoder(w).Encode(map[string]any{
			"authenticatedUser": map[string]any{"id": "1", "providerDisplayName": "Entra"},
		})
	}))
	defer ts.Close()

	cl := azdo.New(ts.URL, apicall.Static("entra-tok"), "Bearer")
	v, err := cl.Viewer(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "Entra", v.DisplayName)
}
