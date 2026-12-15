package status_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/status"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

var now = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

func run(id, workflow, key, state string, st domain.Status, closed time.Time, meta string) domain.Ticket {
	return domain.Ticket{
		ID: id, Project: "js", Kind: domain.KindRun, Title: "run " + id, Status: st, ClosedAt: closed,
		CreatedAt: now.Add(-48 * time.Hour), Meta: json.RawMessage(meta),
		Fields: json.RawMessage(fmt.Sprintf(`{"workflow":%q,"key":%q,"state":%q}`, workflow, key, state)),
	}
}

func step(id, parent string, idx int, st domain.Status, holder string, wait string) domain.Ticket {
	f := fmt.Sprintf(`{"run":%q,"step":"s%d","index":%d`, parent, idx, idx)
	if wait != "" {
		f += fmt.Sprintf(`,"wait":{"conds":[{"type":"time"}],"reason":%q}`, wait)
	}
	return domain.Ticket{ID: id, Project: "js", Kind: domain.KindStep, ParentID: parent, Status: st, Holder: holder, UpdatedAt: now, Fields: json.RawMessage(f + "}")}
}

func ended(ticket, author string, at time.Time, why string) map[string][]domain.Comment {
	return map[string][]domain.Comment{ticket: {{TicketID: ticket, Author: author, CreatedAt: at, Body: "Wait (merge) ended: " + why}}}
}

func merge(a, b map[string][]domain.Comment) map[string][]domain.Comment {
	for k, v := range b {
		a[k] = append(a[k], v...)
	}
	return a
}

func TestBuildEmpty(t *testing.T) {
	t.Parallel()
	got := status.Build(status.Input{Now: now})
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(raw, &m))
	assert.JSONEq(t, `[]`, jsonOf(t, sect(m, "targets")["items"]))
	assert.JSONEq(t, `[]`, jsonOf(t, sect(m, "in_flight")["workflows"]))
	assert.JSONEq(t, `[]`, jsonOf(t, sect(m, "blocked")["items"]))
	assert.JSONEq(t, `[]`, jsonOf(t, sect(m, "merged")["prs"]))
	assert.JSONEq(t, `[]`, jsonOf(t, sect(m, "completed_runs")["runs"]))
	assert.JSONEq(t, `[]`, jsonOf(t, sect(m, "decisions")["items"]))
	for _, s := range []string{"in_flight", "blocked", "merged", "completed_runs", "decisions"} {
		assert.Equal(t, true, sect(m, s)["available"], s)
	}
	assert.Equal(t, false, sect(m, "targets")["available"], "no source is not zero targets")
	assert.NotEmpty(t, sect(m, "targets")["reason"])
}

func jsonOf(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

func TestTargets(t *testing.T) {
	t.Parallel()
	items := []rpc.StatusTarget{{Ref: "o/r#1", Title: "t", HasChecklist: true, Checked: 1, Unchecked: 2}}
	got := status.Build(status.Input{Now: now, Targets: status.Targets{Available: true, Items: items}})
	assert.True(t, got.Targets.Available)
	assert.Empty(t, got.Targets.Reason)
	assert.Equal(t, items, got.Targets.Items)
	got = status.Build(status.Input{Now: now, Targets: status.Targets{Items: items, Reason: "no tracker"}})
	assert.False(t, got.Targets.Available)
	assert.Equal(t, "no tracker", got.Targets.Reason)
	assert.Empty(t, got.Targets.Items, "items of an unavailable source are not shown")
}

func TestInFlight(t *testing.T) {
	t.Parallel()
	later := run("r2", "pr-work", "issue-2", domain.RunNeedsHuman, domain.StatusInProgress, time.Time{}, `{"github":{"repo":"o/r","issue":2}}`)
	later.CreatedAt = now.Add(-time.Hour)
	in := status.Input{
		Now: now,
		Runs: []domain.Ticket{
			later,
			run("r1", "pr-work", "issue-1", domain.RunRunning, domain.StatusInProgress, time.Time{}, `{"github":{"repo":"o/r","issue":1}}`),
			run("r3", "audit", "", domain.RunRunning, domain.StatusOpen, time.Time{}, ""),
			run("r4", "pr-work", "issue-4", domain.RunDone, domain.StatusClosed, now.Add(-time.Hour), ""),
		},
		Steps: []domain.Ticket{
			step("s1c", "r1", 2, domain.StatusOpen, "", "ci on PR"),
			step("s1b", "r1", 1, domain.StatusInProgress, "sess-1", ""),
			step("s1a", "r1", 0, domain.StatusClosed, "", ""),
			step("s1d", "r1", 3, domain.StatusOpen, "", ""),
			step("s4", "r4", 0, domain.StatusInProgress, "", ""),
		},
	}
	got := status.Build(in).InFlight
	assert.Equal(t, 3, got.Runs)
	require.Len(t, got.Workflows, 2)
	assert.Equal(t, "audit", got.Workflows[0].Workflow)
	assert.Equal(t, "pr-work", got.Workflows[1].Workflow)
	runs := got.Workflows[1].Runs
	require.Len(t, runs, 2, "the done run is not in flight")
	assert.Equal(t, "r1", runs[0].ID, "oldest first")
	assert.Equal(t, "issue-1", runs[0].Key)
	assert.Equal(t, "o/r#1", runs[0].Ref)
	assert.Equal(t, []rpc.StatusStep{
		{ID: "s1b", Name: "s1", Status: "in_progress", Holder: "sess-1"},
		{ID: "s1c", Name: "s2", Status: "open", Wait: "ci on PR"},
	}, runs[0].Steps, "a held step and a waiting one; not a closed or an unreached step")
	assert.Equal(t, domain.RunNeedsHuman, runs[1].State)
	assert.Empty(t, runs[1].Steps)
}

func TestBlocked(t *testing.T) {
	t.Parallel()
	at := now.Add(-3 * time.Hour)
	reported := domain.Ticket{
		ID: "b1", Project: "js", Kind: domain.KindTask, Title: "x", Status: domain.StatusOpen, CreatedAt: now.Add(-24 * time.Hour),
		Meta: json.RawMessage(fmt.Sprintf(`{"report":{"state":"blocked","note":"needs creds","by":"sess-1","at":%q}}`, at.Format(time.RFC3339))),
	}
	bare := domain.Ticket{ID: "b0", Project: "js", Kind: domain.KindTask, Title: "y", Status: domain.StatusOpen, CreatedAt: now.Add(-time.Hour)}
	closed := domain.Ticket{ID: "b2", Status: domain.StatusClosed}
	got := status.Build(status.Input{Now: now, Blocked: []domain.Ticket{bare, reported, closed}}).Blocked
	require.Len(t, got.Items, 2)
	assert.Equal(t, "b1", got.Items[0].ID, "oldest first")
	assert.Equal(t, "needs creds", got.Items[0].Note)
	assert.Equal(t, "sess-1", got.Items[0].By)
	assert.True(t, got.Items[0].Since.Equal(at))
	assert.True(t, got.Items[1].Since.Equal(bare.CreatedAt))
}

func TestDecisions(t *testing.T) {
	t.Parallel()
	got := status.Build(status.Input{Now: now, Attention: []rpc.AttentionItem{
		{Kind: rpc.AttentionDecision, ID: "d", Since: now.Add(-90 * time.Minute)},
		{Kind: rpc.AttentionQuestion, ID: "q", Since: now.Add(-time.Minute)},
		{Kind: rpc.AttentionPool, ID: "pool"},
		{Kind: rpc.AttentionIngest, ID: "ingest"},
		{Kind: rpc.AttentionRun, ID: "r", Since: now.Add(time.Minute)},
	}}).Decisions
	require.Len(t, got.Items, 3)
	assert.Equal(t, int64(5400), got.Items[0].AgeSeconds)
	assert.Equal(t, int64(60), got.Items[1].AgeSeconds)
	assert.Equal(t, int64(0), got.Items[2].AgeSeconds, "an item from the future has no negative age")
}

func TestMerged(t *testing.T) {
	t.Parallel()
	since := now.Add(-status.Window)
	runs := []domain.Ticket{
		run("r1", "pr-work", "issue-1", domain.RunDone, domain.StatusClosed, now.Add(-time.Hour), `{"github":{"repo":"o/r","issue":1}}`),
		run("r2", "pr-work", "issue-2", domain.RunDone, domain.StatusClosed, now.Add(-time.Hour), ""),
		run("r3", "pr-work", "issue-3", domain.RunDone, domain.StatusClosed, now.Add(-time.Hour), ""),
		run("r4", "pr-work", "issue-4", domain.RunDone, domain.StatusClosed, now.Add(-time.Hour), ""),
	}
	steps := []domain.Ticket{
		step("s1", "r1", 0, domain.StatusClosed, "", ""),
		step("s1b", "r1", 1, domain.StatusClosed, "", ""),
		step("s2", "r2", 0, domain.StatusClosed, "", ""),
		step("s3", "r3", 0, domain.StatusClosed, "", ""),
	}
	comments := map[string][]domain.Comment{}
	// The same PR twice, on two steps: once, at the earlier time.
	comments = merge(comments, ended("s1", "controller", now.Add(-2*time.Hour), "condition met: o/r#10 merged"))
	comments = merge(comments, ended("s1b", "controller", now.Add(-time.Hour), "condition met: o/r#10 merged"))
	// A PR merged while another wait was on it.
	comments = merge(comments, ended("s2", "controller", now.Add(-3*time.Hour), "invalidated: o/r#11 merged"))
	// Exactly 7 days is inside, a second earlier is outside.
	comments = merge(comments, ended("s3", "controller", since, "condition met: o/r#12 merged; time 2026-01-01T00:00:00Z"))
	comments = merge(comments, ended("s3", "controller", since.Add(-time.Second), "condition met: o/r#13 merged"))
	// Not evidence: another author, another PR outcome, a closed PR.
	comments = merge(comments, ended("s3", "someone", now, "condition met: o/r#14 merged"))
	comments = merge(comments, ended("s3", "controller", now, "invalidated: o/r#15 closed"))
	comments = merge(comments, ended("s3", "controller", now, "condition met: o/r#16 merged!"))
	task := domain.Ticket{ID: "t1", Project: "js", Kind: domain.KindTask}
	comments = merge(comments, ended("t1", "controller", now.Add(-time.Minute), "condition met: o/other#2 merged"))

	got := status.Build(status.Input{Now: now, Runs: runs, Steps: steps, Tasks: []domain.Ticket{task}, Comments: comments})
	var keys []string
	for _, p := range got.Merged.PRs {
		keys = append(keys, fmt.Sprintf("%s#%d", p.Repo, p.Number))
	}
	assert.Equal(t, []string{"o/other#2", "o/r#10", "o/r#11", "o/r#12"}, keys, "newest first")
	assert.Equal(t, 4, got.Merged.Count)
	assert.True(t, got.Merged.Since.Equal(since))
	pr10 := got.Merged.PRs[1]
	assert.True(t, pr10.At.Equal(now.Add(-2*time.Hour)), "the earliest sighting")
	assert.Equal(t, "s1", pr10.Ticket)
	assert.Equal(t, "r1", pr10.Run)
	assert.Equal(t, "issue-1", pr10.Key)
	assert.Equal(t, "o/r#1", pr10.Ref)
	assert.Equal(t, "https://github.com/o/r/pull/10", pr10.URL)
	assert.Empty(t, got.Merged.PRs[0].Run, "a task has no run")

	// r1, r2 and r3 have merge evidence; only r4 is a bare completion.
	require.Len(t, got.CompletedRuns.Runs, 1)
	assert.Equal(t, "r4", got.CompletedRuns.Runs[0].ID)
	assert.Equal(t, 1, got.CompletedRuns.Count)
}

func TestCompletedRuns(t *testing.T) {
	t.Parallel()
	since := now.Add(-status.Window)
	got := status.Build(status.Input{Now: now, Runs: []domain.Ticket{
		run("done-new", "pr-work", "issue-1", domain.RunDone, domain.StatusClosed, now.Add(-time.Hour), `{"github":{"repo":"o/r","issue":1}}`),
		run("done-edge", "pr-work", "issue-2", domain.RunDone, domain.StatusClosed, since, ""),
		run("done-old", "pr-work", "issue-3", domain.RunDone, domain.StatusClosed, since.Add(-time.Second), ""),
		run("cancelled", "pr-work", "issue-4", domain.RunCancelled, domain.StatusClosed, now.Add(-time.Hour), ""),
	}})
	assert.Empty(t, got.Merged.PRs, "a run finishing done is not a merge")
	assert.Zero(t, got.Merged.Count)
	require.Len(t, got.CompletedRuns.Runs, 2)
	assert.Equal(t, "done-new", got.CompletedRuns.Runs[0].ID)
	assert.Equal(t, "o/r#1", got.CompletedRuns.Runs[0].Ref)
	assert.Equal(t, "done-edge", got.CompletedRuns.Runs[1].ID, "closed exactly 7 days ago is inside")
}

func sect(m map[string]any, name string) map[string]any { return m[name].(map[string]any) }
