package control

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func learnings(t *testing.T, c *Controller, f store.LearningFilter) []domain.Learning {
	t.Helper()
	ls, err := knowledge.ListLearnings(t.Context(), c.store, f)
	require.NoError(t, err)
	return ls
}

// startWork starts a work run and claims its first step for a dev session.
func startWork(t *testing.T, c *Controller, key string) (domain.Ticket, domain.Ticket, scope) {
	t.Helper()
	ctx := t.Context()
	if c.metrics == nil {
		c.metrics = testMetrics(t)
	}
	res, err := c.startRun(ctx, c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "work", Vars: map[string]string{"n": "1"}, Key: key}, nil)
	require.NoError(t, err)
	step := res.(rpc.RunResult).Steps[0]
	sess := fakeAgentSession(t, c)
	mustClaim(t, c, step.ID, sess.ID)
	return step, sess, scope{actor: sess.ID, session: sess.ID, project: "js", pool: "dev"}
}

// Pure learnings, memory write/restore, duplicate, and expiry tests live in
// pkg/orchestration/knowledgesvc. The tests below verify controller hooks
// (close, release, resume, question answer, trigger findings) recording into
// knowledgesvc.

func TestLearnStepFailure(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "f1")
	_, err := c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportFailed, Note: "tests flake on CI"})
	require.NoError(t, err)
	_, err = c.closeTicket(ctx, sc, rpc.CloseParams{Resolution: "failed"})
	require.NoError(t, err)
	ls := learnings(t, c, store.LearningFilter{Ticket: step.ID})
	require.Len(t, ls, 1)
	assert.Equal(t, domain.LearningFailure, ls[0].Kind)
	assert.Equal(t, domain.LearningSourceController, ls[0].Source)
	assert.Equal(t, "repo:acme/widget", ls[0].Scope)
	assert.Contains(t, ls[0].Summary, "closed failed")
	assert.Contains(t, ls[0].Summary, "tests flake on CI")
	assert.Contains(t, ls[0].Summary, "step a")
}

func TestLearnRelease(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "r1")
	until := clk.now().Add(time.Hour) // release checks the controller clock
	_, err := c.release(ctx, sc, rpc.ReleaseParams{Reason: "CI later", Until: &until, TimeWait: true})
	require.NoError(t, err)
	assert.Empty(t, learnings(t, c, store.LearningFilter{Ticket: step.ID}), "a deferred release is not a failure")

	step, _, sc = startWork(t, c, "r2")
	_, err = c.release(ctx, sc, rpc.ReleaseParams{Reason: "gave up"})
	require.NoError(t, err)
	ls := learnings(t, c, store.LearningFilter{Ticket: step.ID})
	require.Len(t, ls, 1)
	assert.Contains(t, ls[0].Summary, "released (failure 1/1): gave up")
}

func TestLearnReviewFinding(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "v1")
	_, err := c.closeTicket(ctx, sc, rpc.CloseParams{})
	require.NoError(t, err)

	// The reviewer holds its own ticket and comments the finding there.
	rev := mkTicket(t, c, store.NewTicket{Title: "review", Pool: "plan"})
	rs := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "plan", Fields: json.RawMessage(`{"agent":"fake"}`)})
	mustClaim(t, c, rev.ID, rs.ID)
	_, err = store.AddComment(ctx, c.store, rs.ID, rev.ID, "missing tests for the error path")
	require.NoError(t, err)
	rsc := scope{actor: rs.ID, session: rs.ID, project: "js", pool: "plan"}
	_, err = c.resumeSteps(ctx, rsc, rpc.RunResumeParams{ID: step.ParentID, Step: "a"})
	require.NoError(t, err)

	ls := learnings(t, c, store.LearningFilter{Ticket: step.ID})
	require.Len(t, ls, 1)
	assert.Equal(t, domain.LearningCorrection, ls[0].Kind)
	assert.Contains(t, ls[0].Summary, "review resumed step a")
	assert.Contains(t, ls[0].Summary, "missing tests for the error path")
}

func TestLearnEscalation(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "e1")
	_, err := c.closeTicket(ctx, sc, rpc.CloseParams{Resolution: "failed"}) // retries: 1
	require.NoError(t, err)
	ls := learnings(t, c, store.LearningFilter{Ticket: step.ParentID})
	require.Len(t, ls, 1, "the escalation is one learning on the run")
	assert.Contains(t, ls[0].Summary, "escalated to a human")
	assert.Equal(t, "repo:acme/widget", ls[0].Scope)
	assert.Len(t, learnings(t, c, store.LearningFilter{Ticket: step.ID}), 1, "plus the step failure")
}

func TestLearnAnswer(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "q1")
	out, err := c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Question: "Which base branch?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	_, err = c.answerQuestion(ctx, scope{admin: true, actor: "admin"}, rpc.AnswerParams{ID: q.ID, Text: "use main", From: "@op"})
	require.NoError(t, err)
	ls := learnings(t, c, store.LearningFilter{Ticket: step.ID})
	require.Len(t, ls, 1)
	assert.Equal(t, domain.LearningCorrection, ls[0].Kind)
	assert.Contains(t, ls[0].Summary, "Which base branch?")
	assert.Equal(t, "answer from @op: use main", ls[0].Fix)
}

// triageRun fires the scan for one finding and returns its triage run and
// the diagnose step, claimed by a plan session.
func triageRun(t *testing.T, c *Controller, dir string) (domain.Ticket, domain.Ticket, scope) {
	t.Helper()
	ctx := t.Context()
	if c.metrics == nil {
		c.metrics = testMetrics(t)
	}
	testutil.WriteText(t, filepath.Join(dir, "issues"), "issue-7 no run\n")
	c.runTriggers(ctx, c.config())
	runs := mustList(t, c, store.Filter{Kind: domain.KindRun})
	require.Len(t, runs, 1)
	steps := mustChildren(t, c, runs[0].ID)
	sess := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "plan", Fields: json.RawMessage(`{"agent":"fake"}`)})
	mustClaim(t, c, steps[0].ID, sess.ID)
	return runs[0], steps[0], scope{actor: sess.ID, session: sess.ID, project: "js", pool: "plan"}
}

// TestLearnFinding: a finding's triage run that closes done leaves no
// learning; one that ends needs_human leaves one with the finding and the
// cause (JOB-224).
func TestLearnFinding(t *testing.T) {
	t.Parallel()
	failures := func(c *Controller) []domain.Learning {
		return learnings(t, c, store.LearningFilter{Kind: domain.LearningFailure})
	}

	t.Run("done", func(t *testing.T) {
		t.Parallel()
		c, _, dir := scanController(t)
		run, step, sc := triageRun(t, c, dir)
		assert.Empty(t, failures(c), "firing the scan records nothing")
		_, err := c.closeTicket(t.Context(), sc, rpc.CloseParams{})
		require.NoError(t, err)
		c.completeRun(t.Context(), run.ID)
		assert.Equal(t, domain.RunDone, runStateOf(t, c, run.ID))
		assert.Empty(t, learnings(t, c, store.LearningFilter{}), "step %s closed done", step.ID)
	})

	t.Run("failed", func(t *testing.T) {
		t.Parallel()
		c, _, dir := scanController(t)
		run, _, sc := triageRun(t, c, dir)
		_, err := c.report(t.Context(), sc, rpc.ReportParams{State: rpc.ReportFailed, Note: "cannot reach the tracker"})
		require.NoError(t, err)
		_, err = c.closeTicket(t.Context(), sc, rpc.CloseParams{Resolution: "failed"}) // retries: 1
		require.NoError(t, err)
		assert.Equal(t, domain.RunNeedsHuman, runStateOf(t, c, run.ID))
		var got []domain.Learning
		for _, l := range failures(c) {
			if strings.Contains(l.Summary, "finding issue_no_run") {
				got = append(got, l)
			}
		}
		require.Len(t, got, 1)
		assert.Contains(t, got[0].Summary, "finding issue_no_run on issue-7: no run")
		assert.Contains(t, got[0].Summary, "triage run "+run.ID+" needs a human")
		assert.Contains(t, got[0].Summary, "step diagnose failed: cannot reach the tracker")
		assert.Equal(t, domain.LearningSourceController, got[0].Source)
	})
}

func runStateOf(t *testing.T, c *Controller, id string) string {
	t.Helper()
	r := mustGet(t, c, id)
	f, err := domain.DecodeFields[domain.RunFields](r)
	require.NoError(t, err)
	return f.State
}

func TestMemoryWriteRestore(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	repoFile := filepath.Join(dir, "memory", "memory", "repo", "o__r.md")
	poolFile := filepath.Join(dir, "memory", "memory", "pool", "dev.md")
	require.NoError(t, os.MkdirAll(filepath.Dir(repoFile), 0o755))
	testutil.WriteFile(t, repoFile, []byte("old line\n"), 0o644)

	step := devTask(t, c, "x")
	l, err := c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed on shadowed err variable", Ticket: step.ID})
	require.NoError(t, err)
	id := l.(domain.Learning).ID
	clk.advance(time.Hour)
	_, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "repo/o__r", Text: "new line\n", Learnings: []int64{id}})
	require.NoError(t, err)
	_, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "pool/dev", Text: "pool line\n", Learnings: []int64{id}})
	require.NoError(t, err)
	clk.advance(time.Hour)
	for i := range 2 {
		r := storetest.CreateRun(t, c.store, "work", fmt.Sprintf("m%d", i), nil)
		s := storetest.CreateStep(t, c.store, r.ID, "a", "dev", 0)
		if i == 0 {
			_, err = c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed again on shadowed err variable", Ticket: s.ID})
			require.NoError(t, err)
		}
	}
	clk.advance(time.Minute)

	out, err := c.learnEvaluate(ctx, admin, rpc.LearnEvaluateParams{Runs: 2, Age: 72 * time.Hour})
	require.NoError(t, err)
	res := out.([]domain.MemoryEdit)
	require.Len(t, res, 2)
	for _, e := range res {
		assert.Equal(t, domain.EditNotHelped, e.State, e.Path)
	}
	b, err := os.ReadFile(repoFile)
	require.NoError(t, err)
	assert.Equal(t, "old line\n", string(b), "previous text restored")
	_, err = os.Stat(poolFile)
	assert.ErrorIs(t, err, os.ErrNotExist, "a file the write created is removed")
	got, err := knowledge.GetLearning(ctx, c.store, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningRejected, got.Status)
	assert.Contains(t, got.Gate, "not_helped: ")
}

func TestCuratorGate(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	w := config.EditsWhen{Runs: 2, Age: "72h"}

	why, err := c.editsHold(ctx, w, clk.now())
	require.NoError(t, err)
	assert.Equal(t, "no pending memory edits", why)

	step := devTask(t, c, "x")
	l1, err := c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed on shadowed err variable", Ticket: step.ID})
	require.NoError(t, err)
	id1 := l1.(domain.Learning).ID
	clk.advance(time.Hour)

	const pr = "https://github.com/gfx-labs/jobshop/pull/900"
	_, err = c.learnUpdate(ctx, admin, rpc.LearnUpdateParams{IDs: []int64{id1}, PR: pr})
	require.NoError(t, err)
	edits, err := knowledge.ListEdits(ctx, c.store, "", 0)
	require.NoError(t, err)
	assert.Empty(t, edits, "a pending PR is not an edit yet")

	merged := clk.now()
	_, err = c.learnUpdate(ctx, admin, rpc.LearnUpdateParams{IDs: []int64{id1}, Status: domain.LearningApplied, MergedAt: merged})
	require.NoError(t, err)
	edits, err = knowledge.ListEdits(ctx, c.store, domain.EditPending, 0)
	require.NoError(t, err)
	require.Len(t, edits, 1)
	e := edits[0]
	assert.Equal(t, pr, e.PR)
	assert.Equal(t, []int64{id1}, e.Learnings)
	assert.Equal(t, []string{"dev"}, e.Pools)
	assert.Equal(t, 1, e.Baseline.Recurrence)
	assert.True(t, e.MergedAt.Equal(merged))

	// Applying again does not record a second edit.
	_, err = c.learnUpdate(ctx, admin, rpc.LearnUpdateParams{IDs: []int64{id1}, Status: domain.LearningApplied})
	require.NoError(t, err)
	edits, err = knowledge.ListEdits(ctx, c.store, "", 0)
	require.NoError(t, err)
	assert.Len(t, edits, 1)

	clk.advance(time.Hour)
	why, err = c.editsHold(ctx, w, clk.now())
	require.NoError(t, err)
	assert.Equal(t, "1 pending memory edits, none due", why)
	out, err := c.learnEvaluate(ctx, admin, rpc.LearnEvaluateParams{Runs: 2, Age: 72 * time.Hour})
	require.NoError(t, err)
	assert.Empty(t, out, "not due")

	// Two dev runs since the merge, and the same failure recurs.
	for i := range 2 {
		r := storetest.CreateRun(t, c.store, "work", fmt.Sprintf("g%d", i), nil)
		s := storetest.CreateStep(t, c.store, r.ID, "a", "dev", 0)
		if i == 0 {
			_, err = c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed again on shadowed err variable", Ticket: s.ID})
			require.NoError(t, err)
		}
	}
	clk.advance(time.Minute)
	why, err = c.editsHold(ctx, w, clk.now())
	require.NoError(t, err)
	assert.Empty(t, why, "due after 2 runs")

	out, err = c.learnEvaluate(ctx, admin, rpc.LearnEvaluateParams{Runs: 2, Age: 72 * time.Hour})
	require.NoError(t, err)
	res := out.([]domain.MemoryEdit)
	require.Len(t, res, 1)
	assert.Equal(t, domain.EditNotHelped, res[0].State)
	assert.Equal(t, 2, res[0].After.Runs)
	assert.Equal(t, 1, res[0].After.Recurrence)
	assert.Contains(t, res[0].Reason, "still recurs")

	l, err := knowledge.GetLearning(ctx, c.store, id1)
	require.NoError(t, err)
	assert.Contains(t, l.Gate, "not_helped: ")
	assert.Contains(t, l.Gate, pr)

	why, err = c.editsHold(ctx, w, clk.now())
	require.NoError(t, err)
	assert.Equal(t, "no pending memory edits", why, "evaluated edits leave the trigger")
	_, err = c.learnEvaluate(ctx, admin, rpc.LearnEvaluateParams{ID: e.ID})
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestCuratorGateAge(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	l, err := c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "retry gh on 502", Scope: "pool:dev"})
	require.NoError(t, err)
	id := l.(domain.Learning).ID
	_, err = c.learnUpdate(ctx, admin, rpc.LearnUpdateParams{IDs: []int64{id}, Status: domain.LearningApplied, PR: "https://github.com/gfx-labs/jobshop/pull/901"})
	require.NoError(t, err)

	w := config.EditsWhen{Age: "72h"}
	clk.advance(71 * time.Hour)
	why, err := c.editsHold(ctx, w, clk.now())
	require.NoError(t, err)
	assert.NotEmpty(t, why)
	clk.advance(time.Hour)
	why, err = c.editsHold(ctx, w, clk.now())
	require.NoError(t, err)
	assert.Empty(t, why)

	out, err := c.learnEvaluate(ctx, admin, rpc.LearnEvaluateParams{})
	require.NoError(t, err)
	res := out.([]domain.MemoryEdit)
	require.Len(t, res, 1)
	assert.Equal(t, domain.EditHelped, res[0].State)
	got, err := knowledge.GetLearning(ctx, c.store, id)
	require.NoError(t, err)
	assert.Contains(t, got.Gate, "helped: no steps")
}
