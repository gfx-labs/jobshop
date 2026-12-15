package cli

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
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
		Merged: rpc.StatusMerged{Available: true, Count: 1, PRs: []rpc.StatusPR{
			{Repo: "gfx-labs/jobshop", Number: 9, URL: "https://github.com/gfx-labs/jobshop/pull/9", At: at.Add(-3 * time.Hour), Ticket: "js-s1", Ref: "#5"},
		}},
		CompletedRuns: rpc.StatusCompletedRuns{Available: true, Count: 1, Runs: []rpc.StatusCompletedRun{
			{ID: "js-r2", Project: "js", Workflow: "pr-work", Title: "Done by hand", At: at.Add(-50 * time.Hour)},
		}},
		Decisions: rpc.StatusDecisions{Available: true, Items: []rpc.StatusDecisionItem{
			{Item: rpc.AttentionItem{Kind: rpc.AttentionQuestion, ID: "q1", Title: "Which base?"}, AgeSeconds: 90},
		}},
	}
}

func TestStatusText(t *testing.T) {
	var buf bytes.Buffer
	require.NoError(t, writeStatus(&buf, statusFixture()))
	assert.Equal(t, `status at 2026-12-15T12:00:00Z
targets: unavailable: labels are not in local data
in flight: 1 runs
  pr-work js-r1 running #7: Fix it (2h) [implement in_progress sess]
blocked: 1
  js-b1 Stuck (1h): needs key
merged in the last 7 days: 1 PRs
  gfx-labs/jobshop#9 https://github.com/gfx-labs/jobshop/pull/9 (3h) for #5
completed_runs (no merge evidence) in the last 7 days: 1
  pr-work js-r2 -: Done by hand (2d)
decisions: 1
  question q1: Which base? (1m)
`, buf.String())
}

// TestStatusTextUnavailable: an unavailable section says why, never 0.
func TestStatusTextUnavailable(t *testing.T) {
	s := rpc.StatusSummary{At: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)}
	s.Merged.Reason = "comments unreadable"
	s.InFlight.Reason = "runs unreadable"
	var buf bytes.Buffer
	require.NoError(t, writeStatus(&buf, s))
	out := buf.String()
	assert.Contains(t, out, "merged: unavailable: comments unreadable\n")
	assert.Contains(t, out, "in flight: unavailable: runs unreadable\n")
	assert.Contains(t, out, "decisions: unavailable: ")
	assert.NotContains(t, out, ": 0")
}

func TestStatusTextEmpty(t *testing.T) {
	s := rpc.StatusSummary{
		At:      time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC),
		Targets: rpc.StatusTargets{Available: true}, InFlight: rpc.StatusInFlight{Available: true},
		Blocked: rpc.StatusBlocked{Available: true}, Merged: rpc.StatusMerged{Available: true},
		CompletedRuns: rpc.StatusCompletedRuns{Available: true}, Decisions: rpc.StatusDecisions{Available: true},
	}
	var buf bytes.Buffer
	require.NoError(t, writeStatus(&buf, s))
	assert.Equal(t, `status at 2026-12-15T12:00:00Z
targets: 0
in flight: 0 runs
blocked: 0
merged in the last 7 days: 0 PRs
completed_runs (no merge evidence) in the last 7 days: 0
decisions: 0
`, buf.String())
}

// TestStatusCommand: --json prints the controller's result, the same data
// Desk's GET /api/status returns, and the text form reads the same call.
func TestStatusCommand(t *testing.T) {
	want := statusFixture()
	f := &fakeController{decision: domain.GuardAllow, status: &want}
	g := &Globals{Socket: f.serve(t)}

	buf := captureStdout(t)
	require.NoError(t, parse(t, "status", "--json").Status.Run(g))
	wantJSON, err := json.Marshal(want)
	require.NoError(t, err)
	assert.JSONEq(t, string(wantJSON), buf.String())

	buf.Reset()
	require.NoError(t, parse(t, "status").Status.Run(g))
	assert.Contains(t, buf.String(), "in flight: 1 runs\n")
}

func TestStatusAge(t *testing.T) {
	for in, want := range map[time.Duration]string{
		30 * time.Second: "<1m", 5 * time.Minute: "5m", 3 * time.Hour: "3h", 47 * time.Hour: "47h", 48 * time.Hour: "2d",
	} {
		assert.Equal(t, want, statusAge(in))
	}
}
