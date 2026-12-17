package workflow_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
)

// fakeGitHub serves one PR and its checks.
type fakeGitHub struct {
	pr     github.PRInfo
	checks []github.Check
	prRead int
}

func (f *fakeGitHub) PR(context.Context, string, int) (github.PRInfo, error) {
	f.prRead++
	return f.pr, nil
}

func (f *fakeGitHub) Reviews(context.Context, string, int) ([]github.Review, error) {
	return nil, nil
}

func (f *fakeGitHub) Checks(context.Context, string, int, string, bool) ([]github.Check, error) {
	return f.checks, nil
}

func (f *fakeGitHub) WorkflowRuns(context.Context, string, string) ([]github.WorkflowRun, error) {
	return nil, nil
}

func (f *fakeGitHub) Issue(context.Context, string, int) (github.IssueInfo, error) {
	return github.IssueInfo{}, nil
}
func (f *fakeGitHub) Tag(context.Context, string, string) (bool, error) { return false, nil }
func (f *fakeGitHub) Contains(context.Context, string, string, string) (bool, error) {
	return false, nil
}

type noLinear struct{}

func (noLinear) IssueContext(context.Context, string) (linear.Context, error) {
	return linear.Context{}, nil
}

var t0 = time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)

func pass(gh *fakeGitHub) *workflow.Pass {
	return workflow.NewPass(workflow.Sources{GitHub: gh, Linear: noLinear{}})
}

func checksWait(state string) domain.WaitCond {
	return domain.WaitCond{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: state}
}

// TestEvaluateDoesNotMutate: Evaluate returns the new wait and leaves the
// snapshot as the controller read it, so the controller can still compare
// and apply at the snapshot's revision.
func TestEvaluateDoesNotMutate(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{pr: github.PRInfo{Head: "aaaa1111", State: "open"}, checks: []github.Check{{Name: "go", Bucket: "pending"}}}
	w := domain.Wait{Conds: []domain.WaitCond{checksWait("success")}, Reason: "ci", Since: t0}
	d := workflow.Evaluate(t.Context(), pass(gh), w, t0)
	assert.False(t, d.Clear)
	assert.True(t, d.Save, "the PR head was bound")
	assert.Equal(t, "aaaa1111", d.Wait.Conds[0].Head)
	assert.Empty(t, w.Conds[0].Head, "the snapshot is untouched")
	assert.Empty(t, w.Conds[0].Note)
}

// TestEvaluateAnyAll: any clears on one met condition, all needs every
// one; a condition error keeps the others' progress.
func TestEvaluateAnyAll(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{pr: github.PRInfo{Head: "aaaa1111", State: "open"}, checks: []github.Check{{Name: "go", Bucket: "pass"}}}
	later := domain.WaitCond{Type: domain.WaitTime, At: t0.Add(time.Hour)}
	anyWait := domain.Wait{Conds: []domain.WaitCond{checksWait("success"), later}, Mode: domain.WaitAny, Reason: "r", Since: t0}
	d := workflow.Evaluate(t.Context(), pass(gh), anyWait, t0)
	require.True(t, d.Clear)
	assert.Contains(t, d.Why, "condition met: checks green on aaaa111")

	all := anyWait
	all.Mode = ""
	d = workflow.Evaluate(t.Context(), pass(gh), all, t0)
	require.False(t, d.Clear)
	assert.True(t, d.Wait.Conds[0].Met)
	assert.False(t, d.Wait.Conds[1].Met)
	assert.Equal(t, "time "+later.At.Format(time.RFC3339), d.Wait.Conds[1].Note)

	d = workflow.Evaluate(t.Context(), pass(gh), all, t0.Add(time.Hour))
	assert.True(t, d.Clear)
}

// TestEvaluateTimeout: the timeout escalates once.
func TestEvaluateTimeout(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{pr: github.PRInfo{Head: "aaaa1111", State: "open"}, checks: []github.Check{{Name: "go", Bucket: "pending"}}}
	w := domain.Wait{Conds: []domain.WaitCond{checksWait("success")}, Reason: "ci", Since: t0, Timeout: t0.Add(time.Minute)}
	d := workflow.Evaluate(t.Context(), pass(gh), w, t0)
	assert.False(t, d.TimedOut)
	d = workflow.Evaluate(t.Context(), pass(gh), w, t0.Add(time.Minute))
	require.True(t, d.TimedOut)
	assert.True(t, d.Save)
	assert.True(t, d.Wait.TimedOut)
	d = workflow.Evaluate(t.Context(), pass(gh), d.Wait, t0.Add(2*time.Minute))
	assert.False(t, d.TimedOut, "already escalated")
}

// TestEvaluateHeadMoved: a checks condition bound to a head is invalidated
// when the PR head moves, whatever the checks of the new head say.
func TestEvaluateHeadMoved(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{pr: github.PRInfo{Head: "cccc2222", State: "open"}, checks: []github.Check{{Name: "go", Bucket: "pass"}}}
	cd := checksWait("success")
	cd.Head = "aaaa1111"
	d := workflow.Evaluate(t.Context(), pass(gh), domain.Wait{Conds: []domain.WaitCond{cd}, Reason: "ci", Since: t0}, t0)
	require.True(t, d.Clear)
	assert.Equal(t, "invalidated: acme/widget#5 head moved aaaa111 -> cccc222", d.Why)
}

// TestPassSharesReads: waits on one PR share a fetch within a pass, and a
// new pass reads again.
func TestPassSharesReads(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{pr: github.PRInfo{Head: "aaaa1111", State: "open"}, checks: []github.Check{{Name: "go", Bucket: "pending"}}}
	w := domain.Wait{Conds: []domain.WaitCond{checksWait("success")}, Reason: "ci", Since: t0}
	p := pass(gh)
	workflow.Evaluate(t.Context(), p, w, t0)
	workflow.Evaluate(t.Context(), p, w, t0)
	assert.Equal(t, 1, gh.prRead)
	workflow.Evaluate(t.Context(), pass(gh), w, t0)
	assert.Equal(t, 2, gh.prRead)
}

// TestWakesKeepLateRequests: a request queued after Take, as when an event
// arrives while a pass runs, is not lost; the next Take returns it.
func TestWakesKeepLateRequests(t *testing.T) {
	t.Parallel()
	var w workflow.Wakes
	assert.True(t, w.Subjects(workflow.IssueSubject("Acme/Widget", 5)))
	first := w.Take()
	assert.Equal(t, map[string]bool{"gh:acme/widget#5": true}, first.Subjects)
	assert.Equal(t, workflow.Pending{}, w.Take(), "Take clears")

	w.Items([]domain.InboxItem{{Source: "github", RepoOrTeam: "acme/widget", Number: 5}})
	w.Items([]domain.InboxItem{{Source: "generic"}})
	got := w.Take()
	assert.True(t, got.All)
	assert.True(t, got.Subjects["gh:acme/widget#5"])
	assert.False(t, w.Subjects(), "nothing to queue")
}

func TestSubjects(t *testing.T) {
	t.Parallel()
	cd := domain.WaitCond{Type: domain.WaitChecks, Repo: "Acme/Widget", PR: 5}
	assert.Equal(t, []string{"gh:acme/widget#5", "repo:acme/widget"}, workflow.CondSubjects(cd))
	cd.PR = 0
	assert.Equal(t, []string{"repo:acme/widget"}, workflow.CondSubjects(cd))
	assert.Equal(t, []string{"linear:ENG-1"}, workflow.CondSubjects(domain.WaitCond{Type: domain.WaitReply, Thread: "eng-1"}))
	assert.Empty(t, workflow.CondSubjects(domain.WaitCond{Type: domain.WaitDeploy}))
	assert.Equal(t, []string{"linear:ENG-7"}, workflow.ItemSubjects(domain.InboxItem{Source: "linear", RepoOrTeam: "ENG", Number: 7}))

	met := domain.Wait{Conds: []domain.WaitCond{{Type: domain.WaitRun, Run: "r1", Met: true}}}
	assert.False(t, workflow.Names(&met, map[string]bool{"run:r1": true}), "a met condition names nothing")
	assert.False(t, workflow.Names(nil, map[string]bool{"run:r1": true}))
}

func TestNextDue(t *testing.T) {
	t.Parallel()
	every := time.Minute
	ws := []domain.Wait{
		{Conds: []domain.WaitCond{{Type: domain.WaitTime, At: t0.Add(30 * time.Second)}}},
		{Timeout: t0.Add(10 * time.Second), Conds: []domain.WaitCond{checksWait("success")}},
		{Timeout: t0.Add(time.Second), TimedOut: true},
	}
	assert.Equal(t, 10*time.Second, workflow.NextDue(ws, t0, every), "an escalated timeout no longer sets the timer")
	assert.Equal(t, 0*time.Second, workflow.NextDue(ws, t0.Add(time.Hour), every), "overdue means now")
	assert.Equal(t, every, workflow.NextDue(nil, t0, every))
}

func TestTimerHint(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{"CI on PR #672", "waiting for checks", "Deploy pending", "tag v1 not pushed", "merge queue", "pull request #5"} {
		err := workflow.TimerHint(reason)
		require.ErrorIs(t, err, domain.ErrInvalid, reason)
		assert.ErrorContains(t, err, "jobshop wait add", reason)
	}
	assert.NoError(t, workflow.TimerHint("rate limit backoff"))
}

func TestRunMetaLinear(t *testing.T) {
	t.Parallel()
	w := config.Workflow{Issue: "issue", Repo: "acme/app", Tracker: config.TrackerLinear, LinearWorkspace: "acme"}
	mb, err := workflow.RunMeta(w, map[string]any{"issue": "eng-42"})
	require.NoError(t, err)
	var m map[string]map[string]any
	require.NoError(t, json.Unmarshal(mb, &m))
	assert.Equal(t, map[string]any{"workspace": "acme", "issue": "ENG-42"}, m["linear"])
	assert.Equal(t, map[string]any{"repo": "acme/app"}, m["github"])
	assert.Equal(t, []threads.Thread{{Linear: "ENG-42"}}, threads.Implicit(domain.Ticket{Meta: mb}, nil), "the Linear issue, no GitHub thread for its key")

	_, err = workflow.RunMeta(w, map[string]any{"issue": "42"})
	require.ErrorContains(t, err, "not a Linear issue key")
}

type fakeIssueTracker struct {
	name   string
	issues map[string]issuetracker.Issue
	reads  int
}

func (f *fakeIssueTracker) Name() string { return f.name }

func (f *fakeIssueTracker) GetIssue(_ context.Context, ref domain.IssueRef) (issuetracker.Issue, error) {
	f.reads++
	return f.issues[ref.CanonicalKey()], nil
}

func (f *fakeIssueTracker) ListIssues(context.Context, issuetracker.Query) ([]issuetracker.Issue, error) {
	return nil, nil
}

func (f *fakeIssueTracker) Comments(context.Context, domain.IssueRef, time.Time) ([]issuetracker.Comment, error) {
	return nil, nil
}

func TestEvaluateGenericIssueWaits(t *testing.T) {
	t.Parallel()
	jira := &fakeIssueTracker{
		name: "jira",
		issues: map[string]issuetracker.Issue{
			"jira:PROJ-42": {
				Ref:      domain.IssueRef{Provider: "jira", Key: "PROJ-42"},
				State:    "In Progress",
				Category: issuetracker.CategoryStarted,
				Labels:   []string{"blocked"},
			},
		},
	}
	reg := issuetracker.NewRegistry(jira)
	newPass := func() *workflow.Pass {
		return workflow.NewPass(workflow.Sources{Trackers: reg})
	}

	stateWait := domain.Wait{
		Conds:  []domain.WaitCond{{Type: domain.WaitIssueState, Provider: "jira", Thread: "PROJ-42", State: "completed"}},
		Reason: "jira done",
		Since:  t0,
	}
	labelPresent := domain.Wait{
		Conds:  []domain.WaitCond{{Type: domain.WaitIssueLabel, Thread: "jira:PROJ-42", Label: "ready"}},
		Reason: "jira ready",
		Since:  t0,
	}
	labelAbsent := domain.Wait{
		Conds:  []domain.WaitCond{{Type: domain.WaitIssueLabel, Thread: "jira:PROJ-42", Label: "blocked", Absent: true}},
		Reason: "jira unblocked",
		Since:  t0,
	}

	// One pass caches the GetIssue read across all three waits on PROJ-42.
	p := newPass()
	assert.False(t, workflow.Evaluate(t.Context(), p, stateWait, t0).Clear)
	assert.False(t, workflow.Evaluate(t.Context(), p, labelPresent, t0).Clear)
	assert.False(t, workflow.Evaluate(t.Context(), p, labelAbsent, t0).Clear)
	assert.Equal(t, 1, jira.reads, "pass should cache GetIssue by canonical key")

	// Adding the label satisfies Absent: false; Absent: true stays waiting.
	jira.issues["jira:PROJ-42"] = issuetracker.Issue{
		Ref:      domain.IssueRef{Provider: "jira", Key: "PROJ-42"},
		State:    "In Progress",
		Category: issuetracker.CategoryStarted,
		Labels:   []string{"blocked", "Ready"},
	}
	p = newPass()
	d := workflow.Evaluate(t.Context(), p, labelPresent, t0)
	require.True(t, d.Clear)
	assert.Contains(t, d.Why, "PROJ-42 labeled ready")
	assert.False(t, workflow.Evaluate(t.Context(), p, labelAbsent, t0).Clear)

	// Closing the issue satisfies state (via canonical category) and Absent: false
	// (closed ends a positive label wait), while Absent: true still requires the
	// label to be removed.
	jira.issues["jira:PROJ-42"] = issuetracker.Issue{
		Ref:      domain.IssueRef{Provider: "jira", Key: "PROJ-42"},
		State:    "Done",
		Category: issuetracker.CategoryCompleted,
		Labels:   []string{"blocked"},
	}
	p = newPass()
	d = workflow.Evaluate(t.Context(), p, stateWait, t0)
	require.True(t, d.Clear)
	assert.Contains(t, d.Why, "PROJ-42 is Done")
	d = workflow.Evaluate(t.Context(), p, labelPresent, t0)
	require.True(t, d.Clear)
	assert.Contains(t, d.Why, "PROJ-42 closed (Done)")
	assert.False(t, workflow.Evaluate(t.Context(), p, labelAbsent, t0).Clear)

	// Removing the label clears Absent: true.
	jira.issues["jira:PROJ-42"] = issuetracker.Issue{
		Ref:      domain.IssueRef{Provider: "jira", Key: "PROJ-42"},
		State:    "Done",
		Category: issuetracker.CategoryCompleted,
	}
	d = workflow.Evaluate(t.Context(), newPass(), labelAbsent, t0)
	require.True(t, d.Clear)
	assert.Contains(t, d.Why, "PROJ-42 no longer labeled blocked")
}

func TestEvaluateLinearViaTrackerRegistry(t *testing.T) {
	t.Parallel()
	lin := &fakeIssueTracker{
		name: "linear",
		issues: map[string]issuetracker.Issue{
			"linear:ENG-9": {
				Ref:      domain.IssueRef{Provider: "linear", Key: "ENG-9"},
				State:    "Done",
				Category: issuetracker.CategoryCompleted,
			},
		},
	}
	p := workflow.NewPass(workflow.Sources{
		Linear:   noLinear{},
		Trackers: issuetracker.NewRegistry(lin),
	})
	w := domain.Wait{
		Conds:  []domain.WaitCond{{Type: domain.WaitLinearState, Thread: "ENG-9", State: "completed"}},
		Reason: "linear done",
		Since:  t0,
	}
	d := workflow.Evaluate(t.Context(), p, w, t0)
	require.True(t, d.Clear)
	assert.Equal(t, 1, lin.reads)
	assert.Contains(t, d.Why, "ENG-9 is Done")
}

func TestGenericIssueSubjectsAndWakeMatching(t *testing.T) {
	t.Parallel()
	stateCond := domain.WaitCond{Type: domain.WaitIssueState, Provider: "jira", Thread: "PROJ-42", State: "Done"}
	labelCond := domain.WaitCond{Type: domain.WaitIssueLabel, Thread: "jira:PROJ-42", Label: "ready"}
	replyCond := domain.WaitCond{Type: domain.WaitReply, Thread: "jira:PROJ-42"}
	scopedReply := domain.WaitCond{Type: domain.WaitReply, Thread: "azdo:org/proj#99"}

	assert.Equal(t, []string{"jira:proj-42"}, workflow.CondSubjects(stateCond))
	assert.Equal(t, []string{"jira:proj-42"}, workflow.CondSubjects(labelCond))
	assert.Equal(t, []string{"jira:proj-42"}, workflow.CondSubjects(replyCond))
	assert.Equal(t, []string{"azdo:org/proj#99"}, workflow.CondSubjects(scopedReply))

	var wakes workflow.Wakes
	assert.True(t, wakes.Items([]domain.InboxItem{{Source: "jira", RepoOrTeam: "PROJ", Number: 42}}))
	pending := wakes.Take()
	assert.False(t, pending.All)
	assert.True(t, workflow.Names(&domain.Wait{Conds: []domain.WaitCond{stateCond}}, pending.Subjects))
	assert.True(t, workflow.Names(&domain.Wait{Conds: []domain.WaitCond{labelCond}}, pending.Subjects))
	assert.True(t, workflow.Names(&domain.Wait{Conds: []domain.WaitCond{replyCond}}, pending.Subjects))
	assert.False(t, workflow.Names(&domain.Wait{Conds: []domain.WaitCond{scopedReply}}, pending.Subjects))

	assert.True(t, wakes.Items([]domain.InboxItem{{Source: "azdo", RepoOrTeam: "org/proj", Number: 99}}))
	pending = wakes.Take()
	assert.True(t, workflow.Names(&domain.Wait{Conds: []domain.WaitCond{scopedReply}}, pending.Subjects))
}
