package desk

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func statusFixture() rpc.StatusSummary {
	at := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	return rpc.StatusSummary{
		At:      at,
		Targets: rpc.StatusTargets{Reason: "labels are not in local data", Items: []rpc.StatusTarget{}},
		InFlight: rpc.StatusInFlight{Available: true, Runs: 1, Workflows: []rpc.StatusWorkflowRuns{{
			Workflow: "pr-work",
			Runs: []rpc.StatusRun{{
				ID: "js-r1", Project: "js", Title: "Fix it", State: "running", Ref: "#7", Since: at.Add(-2 * time.Hour),
				Steps: []rpc.StatusStep{{ID: "js-s1", Name: "implement", Status: "in_progress", Holder: "sess"}},
			}},
		}}},
		Blocked: rpc.StatusBlocked{Available: true, Items: []rpc.StatusBlockedItem{{ID: "js-b1", Project: "js", Kind: "task", Title: "Stuck", Note: "needs key", Since: at.Add(-time.Hour)}}},
		Merged: rpc.StatusMerged{Available: true, Since: at.Add(-7 * 24 * time.Hour), Count: 1, PRs: []rpc.StatusPR{
			{Repo: "gfx-labs/jobshop", Number: 9, URL: "https://github.com/gfx-labs/jobshop/pull/9", At: at.Add(-3 * time.Hour), Ticket: "js-s1"},
		}},
		CompletedRuns: rpc.StatusCompletedRuns{Available: true, Since: at.Add(-7 * 24 * time.Hour), Runs: []rpc.StatusCompletedRun{}},
		Decisions:     rpc.StatusDecisions{Available: true, Items: []rpc.StatusDecisionItem{}},
	}
}

// TestStatusSummary: the body is the controller's result unchanged,
// including an unavailable section and empty lists as [].
func TestStatusSummary(t *testing.T) {
	want := statusFixture()
	ctl := &fakeCtl{results: map[string]any{rpc.MethodStatusSummary: want}}
	h := New(Config{}, ctl, nil).Handler()
	w := get(t, h, "/api/status", nil)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	wantJSON, err := json.Marshal(want)
	require.NoError(t, err)
	assert.JSONEq(t, string(wantJSON), w.Body.String())
	assert.Contains(t, w.Body.String(), `"available":false`)
	assert.Equal(t, []string{rpc.MethodStatusSummary + " {}"}, ctl.calls)

	var got rpc.StatusSummary
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.False(t, got.Targets.Available)
	assert.Equal(t, "labels are not in local data", got.Targets.Reason)
}

func TestStatusSummaryEmpty(t *testing.T) {
	empty := rpc.StatusSummary{
		At:       time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC),
		Targets:  rpc.StatusTargets{Available: true, Items: []rpc.StatusTarget{}},
		InFlight: rpc.StatusInFlight{Available: true, Workflows: []rpc.StatusWorkflowRuns{}},
		Blocked:  rpc.StatusBlocked{Available: true, Items: []rpc.StatusBlockedItem{}},
		Merged:   rpc.StatusMerged{Available: true, PRs: []rpc.StatusPR{}},
		CompletedRuns: rpc.StatusCompletedRuns{
			Available: true, Runs: []rpc.StatusCompletedRun{},
		},
		Decisions: rpc.StatusDecisions{Available: true, Items: []rpc.StatusDecisionItem{}},
	}
	h := New(Config{}, &fakeCtl{results: map[string]any{rpc.MethodStatusSummary: empty}}, nil).Handler()
	w := get(t, h, "/api/status", nil)
	require.Equal(t, http.StatusOK, w.Code)
	assert.NotContains(t, w.Body.String(), "null")
}

// TestStatusSummaryForbidden: a caller the controller refuses (no attention
// grant) gets 403, and nothing of the summary.
func TestStatusSummaryForbidden(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{rpc.MethodStatusSummary: fmt.Errorf("status.summary: %w", rpc.ErrForbidden)}}
	h := New(Config{}, ctl, nil).Handler()
	w := get(t, h, "/api/status", nil)
	assert.Equal(t, http.StatusForbidden, w.Code)
	assert.JSONEq(t, `{"error":"forbidden: status.summary: forbidden","code":"forbidden"}`, w.Body.String())
}
