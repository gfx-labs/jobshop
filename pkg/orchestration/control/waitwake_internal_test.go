package control

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	recPR     = `{"number":5,"state":"open","merged":false,"head":{"sha":"aaaa1111bbbb","ref":"issue-5"}}`
	recChecks = `[{"name":"build","bucket":"pass"},{"name":"lint","bucket":"pending"}]`
)

// fakePRs serves recorded PR, issue, check and workflow run responses for wait tests.
type fakePRs struct {
	mu      sync.Mutex
	pr      map[string]string
	reviews map[string][]github.Review
	checks  map[string]string
	issues  map[string]string
	runs    map[string]string
	calls   int
}

func (f *fakePRs) set(pr string, reviews []github.Review, checks string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pr["acme/widget#5"], f.reviews["acme/widget#5"], f.checks["acme/widget#5"] = pr, reviews, checks
}

func (f *fakePRs) PR(_ context.Context, repo string, n int) (github.PRInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return github.ParsePR([]byte(f.pr[workflow.PRKey(repo, n)]))
}

func (f *fakePRs) Reviews(_ context.Context, repo string, n int) ([]github.Review, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reviews[workflow.PRKey(repo, n)], nil
}

func (f *fakePRs) Checks(_ context.Context, repo string, n int, _ string, _ bool) ([]github.Check, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []github.Check
	return out, json.Unmarshal([]byte(f.checks[workflow.PRKey(repo, n)]), &out)
}

func (f *fakePRs) Issue(_ context.Context, repo string, n int) (github.IssueInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return github.ParseIssue([]byte(f.issues[workflow.PRKey(repo, n)]))
}

func (f *fakePRs) Tag(_ context.Context, repo, tag string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.issues["tag:"+repo+"@"+tag]
	return ok, nil
}

func (f *fakePRs) Contains(_ context.Context, _ string, sha, head string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return github.CompareContains(f.issues["compare:"+sha+"..."+head]), nil
}

func (f *fakePRs) WorkflowRuns(_ context.Context, _, sha string) ([]github.WorkflowRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.runs[sha] == "" {
		return nil, nil
	}
	return github.ParseRunList([]byte(f.runs[sha]))
}

func waitController(t *testing.T) (*Controller, *scanClock, *fakePRs, *fakeThreads) {
	t.Helper()
	c, clk, threads := subController(t)
	prs := &fakePRs{
		pr: map[string]string{}, reviews: map[string][]github.Review{}, checks: map[string]string{},
		issues: map[string]string{}, runs: map[string]string{},
	}
	return c, clk, prs, threads
}

func sessScope(s domain.Ticket) scope {
	return scope{actor: s.ID, session: s.ID, project: s.Project, pool: s.Pool}
}

// TestWaitWebhookResume (#679): a CI completion webhook resumes a
// --resume waiting step through the one ingest path (receiver, spool,
// drain, inbox, targeted wait wake) with the real pumps running and the
// fake clock never advanced, so no timer is involved.
func TestWaitWebhookResume(t *testing.T) {
	t.Parallel()
	c, clk, prs, threads := waitController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	step := devTask(t, c, "implement")
	mustClaim(t, c, step.ID, sess.ID)
	prs.set(recPR, nil, recChecks)
	_, err := c.waitAdd(ctx, sessScope(sess), rpc.WaitAddParams{
		Conds: []domain.WaitCond{
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"},
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "failure"},
		},
		Any: true, Resume: true, Reason: "CI on PR #5",
	})
	require.NoError(t, err)
	// The pump's first full pass is the startup reconcile; drop the wake
	// waitAdd queued so only the webhook can wake it below.
	c.waits.Take()

	pctx, cancel := context.WithCancel(ctx)
	c.ctx = pctx
	t.Cleanup(func() { cancel(); c.wg.Wait(); c.queue().CloseSpool() })
	c.wg.Go(func() { c.waits.Run(c.ctx, c.waitHost(prs, threads)) })
	c.wg.Go(c.pumpDrain)
	// Both pumps parked on their timers: the first full pass is done.
	require.True(t, clk.WaitFor(2, ctx.Done()))
	require.NotNil(t, waitOf(mustGet(t, c, step.ID)), "checks still pending")

	prs.set(recPR, nil, `[{"name":"build","bucket":"pass"},{"name":"lint","bucket":"pass"}]`)
	sp, err := c.queue().Spool(ctx)
	require.NoError(t, err)
	ep := config.IngestEndpoint{Name: "gh", Source: config.IngestGitHub}
	h := &ingest.Handler{
		Spool: sp, Endpoints: []config.IngestEndpoint{ep},
		Secret:  func(config.IngestEndpoint) (ingest.Secret, error) { return ingest.Secret{Key: []byte("s")}, nil },
		Now:     c.now,
		Log:     slog.New(slog.DiscardHandler),
		OnSpool: func(ingest.Delivery) { c.queue().WakeDrain() },
	}
	body := `{"action":"completed","repository":{"full_name":"acme/widget"},"check_suite":{"conclusion":"success","pull_requests":[{"number":5}]}}`
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/github/gh", strings.NewReader(body))
	req.Header.Set("X-GitHub-Event", "check_suite")
	req.Header.Set("X-GitHub-Delivery", "ci-1")
	req.Header.Set("X-Hub-Signature-256", "sha256="+sign("s", []byte(body)))
	w := httptest.NewRecorder()
	h.Mux().ServeHTTP(w, req)
	require.Equal(t, http.StatusAccepted, w.Code)

	start := clk.now()
	// clearWait clears the wait, then comments: wait for both, or the
	// read can land between the two writes.
	lastComment := func() string {
		th, err := c.store.Thread(ctx, step.ID, store.Parts{Comments: true})
		if err != nil || len(th.Comments) == 0 {
			return ""
		}
		return th.Comments[len(th.Comments)-1].Body
	}
	untilCommit(t, c, func() bool {
		return waitOf(mustGet(t, c, step.ID)) == nil && strings.Contains(lastComment(), "Wait (CI on PR #5) ended")
	}, "the webhook resumes the step without a timer")
	assert.Equal(t, start, clk.now(), "fake time did not move")
	got := mustGet(t, c, step.ID)
	assert.Equal(t, sess.ID, got.Holder, "resume pre-assigns the parking session")
	assert.Contains(t, lastComment(), "checks green on aaaa111")
}

// commitBound fails a commit wait that never comes. It is only reached on
// failure, so it is generous for a CPU-starved -race run (JOB-84).
const commitBound = 2 * time.Minute

// untilCommit checks cond after each store commit until it holds. cond
// runs on the test goroutine, so nothing asserts after the test returns
// (require.Eventually's condition goroutine could, JOB-84). It needs a
// controller whose store kicks c.events (subController), with no
// pumpEvents draining the wake.
func untilCommit(t *testing.T, c *Controller, cond func() bool, msg string) {
	t.Helper()
	bound := time.After(commitBound)
	for !cond() {
		select {
		case <-c.events.Wake():
		case <-bound:
			require.True(t, cond(), msg)
			return
		}
	}
}

// TestReportWaitingWait (JOB-202): report waiting -q --wait files the
// question and parks the step on it in one call; answering the question
// wakes the wait and resumes the step.
func TestReportWaitingWait(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
	step := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "await", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"await","index":0,"retries":3,"failures":0}`),
	})
	sess := mkSession(t, c)
	mustClaim(t, c, step.ID, sess.ID)
	out, err := c.report(ctx, sessScope(sess), rpc.ReportParams{
		State: rpc.ReportWaiting, Note: "sign-off", Question: "Approve the funds-risk change?",
		Context: "Reviewing the change.\nIt moves funds.", Wait: true,
	})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	require.NotNil(t, q)

	got := mustGet(t, c, step.ID)
	w := waitOf(got)
	require.NotNil(t, w)
	assert.Equal(t, []domain.WaitCond{{Type: domain.WaitQuestion, Question: q.ID}}, w.Conds)
	assert.True(t, w.Resume)
	assert.Equal(t, sess.ID, w.Session)
	assert.Empty(t, got.Holder, "released")
	assert.Equal(t, domain.StatusOpen, got.Status)
	c.waits.Take() // the park queued a full pass

	_, err = c.answerQuestion(ctx, scope{admin: true, actor: "admin"}, rpc.AnswerParams{ID: q.ID, Text: "yes"})
	require.NoError(t, err)
	wake := c.waits.Take()
	require.False(t, wake.All)
	c.waits.Reconcile(ctx, c.waitHost(prs, threads), wake)
	got = mustGet(t, c, step.ID)
	assert.Nil(t, waitOf(got))
	assert.Equal(t, sess.ID, got.Holder)
}
