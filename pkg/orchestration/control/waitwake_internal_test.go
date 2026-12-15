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

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWaitWebhookResume (#679): a CI completion webhook resumes a
// --resume waiting step through the one ingest path (receiver, spool,
// drain, inbox, targeted wait wake) with the real pumps running and the
// fake clock never advanced, so no timer is involved.
func TestWaitWebhookResume(t *testing.T) {
	t.Parallel()
	c, clk, prs, threads := waitController(t)
	c.waitSource, c.subSource = prs, threads
	c.waitWake = make(chan struct{}, 1)
	ctx := t.Context()
	sess := mkSession(t, c)
	step := mkTicket(t, c, store.NewTicket{Title: "implement", Pool: "dev"})
	_, _, err := c.store.Claim(ctx, step.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	prs.set(recPR, `[[]]`, recChecks)
	_, err = c.waitAdd(ctx, sessScope(sess), rpc.WaitAddParams{
		Conds: []domain.WaitCond{
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"},
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "failure"},
		},
		Any: true, Resume: true, Reason: "CI on PR #5",
	})
	require.NoError(t, err)
	// The pump's first full pass is the startup reconcile; drop the wake
	// waitAdd queued so only the webhook can wake it below.
	c.waitWakes.Take()
	select {
	case <-c.waitWake:
	default:
	}

	pctx, cancel := context.WithCancel(ctx)
	c.ctx = pctx
	t.Cleanup(func() { cancel(); c.wg.Wait(); c.queue().CloseSpool() })
	c.wg.Go(c.pumpWaits)
	c.wg.Go(c.pumpDrain)
	// Both pumps parked on their timers: the first full pass is done.
	require.True(t, clk.WaitFor(2, ctx.Done()))
	require.NotNil(t, waitOf(mustGet(t, c, step.ID)), "checks still pending")

	prs.set(recPR, `[[]]`, `[{"name":"build","bucket":"pass"},{"name":"lint","bucket":"pass"}]`)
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
		case <-c.events.wake:
		case <-bound:
			require.True(t, cond(), msg)
			return
		}
	}
}

// TestWaitWakeTargeted (#679): a wake for one PR evaluates only the
// waits on it; a run state change wakes the waits on that run.
func TestWaitWakeTargeted(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	green := `[{"name":"build","bucket":"pass"}]`
	prs.set(recPR, `[[]]`, green)
	prs.mu.Lock()
	prs.pr["acme/widget#6"], prs.checks["acme/widget#6"] = recPR, green
	prs.mu.Unlock()
	park := func(n int) domain.Ticket {
		tk := mkTicket(t, c, store.NewTicket{Title: "t", Pool: "dev"})
		_, err := c.waitAdd(ctx, admin, rpc.WaitAddParams{ID: tk.ID, Reason: "ci", Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: n, State: "success"}}})
		require.NoError(t, err)
		return tk
	}
	five, six := park(5), park(6)
	c.waitWakes.Take()

	c.wakeWaitsFor([]domain.InboxItem{{Source: "github", RepoOrTeam: "Acme/Widget", Number: 5}})
	w := c.waitWakes.Take()
	assert.False(t, w.All)
	c.pollWaitsOn(ctx, prs, threads, w.Subjects)
	assert.Nil(t, waitOf(mustGet(t, c, five.ID)), "PR 5's wait evaluated and cleared")
	assert.NotNil(t, waitOf(mustGet(t, c, six.ID)), "PR 6's wait not evaluated")

	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
	f, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	_, err = c.setRunState(ctx, "controller", run, f, domain.RunDone, "")
	require.NoError(t, err)
	assert.True(t, c.waitWakes.Take().Subjects[workflow.RunSubject(run.ID)], "run state change wakes its waits")

	c.wakeWaitsFor([]domain.InboxItem{{Source: "github", RepoOrTeam: "acme/widget"}})
	assert.True(t, c.waitWakes.Take().Subjects[workflow.RepoSubject("acme/widget")], "an event with no number names the repo")

	c.wakeWaitsFor([]domain.InboxItem{{Source: "generic"}})
	assert.True(t, c.waitWakes.Take().All, "an item with no subject wakes a full pass")
}

// TestWaitNextTime (#679): the pump sleeps until the earliest time
// condition, not the whole interval.
func TestWaitNextTime(t *testing.T) {
	t.Parallel()
	c, clk, _, _ := waitController(t)
	at := clk.now().Add(30 * time.Second)
	tk := mkTicket(t, c, store.NewTicket{Title: "t", Pool: "dev"})
	_, err := c.waitAdd(t.Context(), scope{admin: true, actor: "admin"}, rpc.WaitAddParams{ID: tk.ID, Reason: "later", Conds: []domain.WaitCond{{Type: domain.WaitTime, At: at}}})
	require.NoError(t, err)
	assert.Equal(t, 30*time.Second, c.untilNextTime(t.Context()))
}

// TestWaitStaleSnapshot (JOB-144): a decision made from a wait snapshot
// is applied at the snapshot's revision. If the wait was cleared by hand
// and parked again on another condition while the pass was reading
// GitHub, the old decision fails with a conflict and the new wait stays.
func TestWaitStaleSnapshot(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	tk := mkTicket(t, c, store.NewTicket{Title: "ci", Pool: "dev"})
	prs.set(recPR, `[[]]`, `[{"name":"go","bucket":"pass"}]`)
	park := func(reason string) {
		_, err := c.waitAdd(ctx, admin, rpc.WaitAddParams{ID: tk.ID, Reason: reason, Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"}}})
		require.NoError(t, err)
	}
	park("first")
	stale := mustGet(t, c, tk.ID)

	// Another actor clears the wait and parks a new one after the pass
	// listed the ticket.
	_, err := c.waitClear(ctx, admin, rpc.WaitClearParams{ID: tk.ID, Reason: "by hand"})
	require.NoError(t, err)
	park("second")

	// The pass read green checks for the stale snapshot: clearing the new
	// wait on that observation would be wrong.
	pass := c.newWaitPass(prs, threads)
	err = c.evalWait(ctx, pass, stale)
	require.ErrorIs(t, err, domain.ErrConflict)
	w := waitOf(mustGet(t, c, tk.ID))
	require.NotNil(t, w, "the newer wait is untouched")
	assert.Equal(t, "second", w.Reason)

	// The next pass evaluates the current wait.
	c.pollWaits(ctx, prs, threads)
	assert.Nil(t, waitOf(mustGet(t, c, tk.ID)))
}

// fakeLinearWait serves Linear issue contexts by key.
type fakeLinearWait struct {
	mu sync.Mutex
	is map[string]linear.Context
}

func (f *fakeLinearWait) IssueContext(_ context.Context, key string) (linear.Context, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.is[key], nil
}

func (f *fakeLinearWait) set(key, state, typ string, labels ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.is[key] = linear.Context{Issue: linear.Issue{Identifier: key, State: linear.State{Name: state, Type: typ}}, Labels: labels}
}

// TestWaitEventKinds (JOB-11): github.tag, deploy, run, linear.state and
// linear.label each hold the ticket until their condition holds, then
// release it, and not before.
func TestWaitEventKinds(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	lin := &fakeLinearWait{is: map[string]linear.Context{}}
	c.linearWait = lin
	c.opt.Commit = "dddd0000"
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	lin.set("ENG-1", "In Progress", "started", "Blocked")

	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "dep", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
	park := func(title string, cd domain.WaitCond) domain.Ticket {
		tk := mkTicket(t, c, store.NewTicket{Title: title, Pool: "dev"})
		_, err := c.waitAdd(ctx, admin, rpc.WaitAddParams{ID: tk.ID, Reason: title, Conds: []domain.WaitCond{cd}})
		require.NoError(t, err)
		return tk
	}
	tag := park("tag", domain.WaitCond{Type: domain.WaitTag, Repo: "acme/widget", Tag: "v1.2.3"})
	dep := park("deploy", domain.WaitCond{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "aaaa1111"})
	rn := park("run", domain.WaitCond{Type: domain.WaitRun, Run: run.ID, State: "done"})
	st := park("state", domain.WaitCond{Type: domain.WaitLinearState, Thread: "ENG-1", State: "done"})
	lb := park("label", domain.WaitCond{Type: domain.WaitLinearLabel, Thread: "ENG-1", Label: "blocked", Absent: true})

	prs.issues["compare:aaaa1111...dddd0000"] = "behind"
	c.pollWaits(ctx, prs, threads)
	assert.Empty(t, readyIDs(t, c), "nothing holds yet")
	// #716: an unmet condition's note must not read as met.
	assert.Equal(t, "deployed dddd000 does not contain aaaa111 yet", waitOf(mustGet(t, c, dep.ID)).Conds[0].Note)
	assert.Equal(t, "tag v1.2.3 not pushed to acme/widget yet", waitOf(mustGet(t, c, tag.ID)).Conds[0].Note)

	prs.issues["tag:acme/widget@v1.2.3"] = ""
	prs.issues["compare:aaaa1111...dddd0000"] = "ahead"
	c.pollWaits(ctx, prs, threads)
	assert.ElementsMatch(t, []string{tag.ID, dep.ID}, readyIDs(t, c))
	cs, err := store.Comments(ctx, c.store, dep.ID)
	require.NoError(t, err)
	assert.Contains(t, cs[len(cs)-1].Body, "deployed dddd000 contains aaaa111")

	_, err = c.store.Update(ctx, "controller", run.ID, store.Update{Fields: json.RawMessage(`{"workflow":"w","state":"done"}`)})
	require.NoError(t, err)
	lin.set("ENG-1", "Done", "completed", "Blocked")
	c.pollWaits(ctx, prs, threads)
	assert.ElementsMatch(t, []string{tag.ID, dep.ID, rn.ID, st.ID}, readyIDs(t, c), "state matches the type, case-insensitive")
	assert.NotNil(t, waitOf(mustGet(t, c, lb.ID)), "label still present")

	lin.set("ENG-1", "Done", "completed")
	c.pollWaits(ctx, prs, threads)
	assert.Nil(t, waitOf(mustGet(t, c, lb.ID)))
}

// TestWaitRunCancelled: a done wait on a cancelled run is invalidated; a
// closed wait holds.
func TestWaitRunCancelled(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "dep", Fields: json.RawMessage(`{"workflow":"w","state":"cancelled"}`)})
	a := mkTicket(t, c, store.NewTicket{Title: "a", Pool: "dev"})
	b := mkTicket(t, c, store.NewTicket{Title: "b", Pool: "dev"})
	for id, state := range map[string]string{a.ID: "done", b.ID: "closed"} {
		_, err := c.waitAdd(ctx, admin, rpc.WaitAddParams{ID: id, Reason: "dep", Conds: []domain.WaitCond{{Type: domain.WaitRun, Run: run.ID, State: state}}})
		require.NoError(t, err)
	}
	c.pollWaits(ctx, prs, threads)
	cs, err := store.Comments(ctx, c.store, a.ID)
	require.NoError(t, err)
	assert.Contains(t, cs[len(cs)-1].Body, "invalidated: run "+run.ID+" was cancelled")
	cs, err = store.Comments(ctx, c.store, b.ID)
	require.NoError(t, err)
	assert.Contains(t, cs[len(cs)-1].Body, "condition met: run "+run.ID+" ended (cancelled)")
}

// TestWaitDeployNoCommit: a controller with no build commit refuses a
// deploy wait instead of parking a ticket that can never clear.
func TestWaitDeployNoCommit(t *testing.T) {
	t.Parallel()
	c, _, _, _ := waitController(t)
	a := mkTicket(t, c, store.NewTicket{Title: "a", Pool: "dev"})
	_, err := c.waitAdd(t.Context(), scope{admin: true, actor: "admin"}, rpc.WaitAddParams{
		ID: a.ID, Reason: "deploy",
		Conds: []domain.WaitCond{{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "aaaa1111"}},
	})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.ErrorContains(t, err, "reports no build commit")
}

func TestWaitEventKindsValidate(t *testing.T) {
	t.Parallel()
	for _, cd := range []domain.WaitCond{
		{Type: domain.WaitTag, Repo: "acme/widget"},
		{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "main"},
		{Type: domain.WaitRun, Run: "js-1", State: "running"},
		{Type: domain.WaitQuestion},
		{Type: domain.WaitLinearState, Thread: "acme/widget#1", State: "Done"},
		{Type: domain.WaitLinearLabel, Thread: "ENG-1"},
	} {
		w := &domain.Wait{Reason: "x", Conds: []domain.WaitCond{cd}}
		require.ErrorIs(t, w.Validate(), domain.ErrInvalid, "%+v", cd)
	}
}

// TestReleaseGuard (JOB-11): release --until for CI, a PR, a deploy, a
// tag or a merge is refused with the wait add line; --time-wait and a
// reason that is a real timer pass.
func TestReleaseGuard(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	until := clk.now().Add(30 * time.Minute)
	_, _, sc := startWork(t, c, "r1")
	for _, reason := range []string{"CI on PR #672", "waiting for checks", "Deploy pending", "tag v1 not pushed", "merge queue"} {
		_, err := c.release(ctx, sc, rpc.ReleaseParams{Reason: reason, Until: &until})
		require.ErrorIs(t, err, domain.ErrInvalid, reason)
		assert.ErrorContains(t, err, "jobshop wait add", reason)
	}
	_, err := c.release(ctx, sc, rpc.ReleaseParams{Reason: "precise: the deploy window opens at 18:00", Until: &until, TimeWait: true})
	require.NoError(t, err)

	_, _, sc = startWork(t, c, "r2")
	_, err = c.release(ctx, sc, rpc.ReleaseParams{Reason: "rate limit backoff", Until: &until})
	require.NoError(t, err, "not an event")
}

// questionStep claims a step for a new session and has it report waiting
// with a question. wait parks it on the question in the same call.
func questionStep(t *testing.T, c *Controller, wait bool) (step, sess domain.Ticket, q domain.Ticket) {
	t.Helper()
	ctx := t.Context()
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
	step = mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "await", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"await","index":0,"retries":3,"failures":0}`),
	})
	sess = mkSession(t, c)
	_, _, err := c.store.Claim(ctx, step.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	out, err := c.report(ctx, sessScope(sess), rpc.ReportParams{
		State: rpc.ReportWaiting, Note: "sign-off", Question: "Approve the funds-risk change?",
		Context: "Reviewing the change.\nIt moves funds.", Wait: wait,
	})
	require.NoError(t, err)
	require.NotNil(t, out.(rpc.ReportResult).Question)
	return step, sess, *out.(rpc.ReportResult).Question
}

func parkOnQuestion(t *testing.T, c *Controller, step, sess domain.Ticket, q domain.Ticket, conds ...domain.WaitCond) {
	t.Helper()
	_, err := c.waitAdd(t.Context(), sessScope(sess), rpc.WaitAddParams{
		ID: step.ID, Conds: append([]domain.WaitCond{{Type: domain.WaitQuestion, Question: q.ID}}, conds...),
		Any: len(conds) > 0, Resume: true, Reason: "sign-off " + q.ID,
	})
	require.NoError(t, err)
}

// pumpQuestionWake runs what the wait pump does after a targeted wake.
func pumpQuestionWake(t *testing.T, c *Controller, prs *fakePRs, ths *fakeThreads) {
	t.Helper()
	w := c.waitWakes.Take()
	require.False(t, w.All)
	c.pollWaitsOn(t.Context(), prs, ths, w.Subjects)
}

// TestWaitQuestionAnswered (JOB-202): a step parks on its question with
// resume; the answer wakes the wait at once, clears it and hands the step
// back to the parking session. Nothing else changes first.
func TestWaitQuestionAnswered(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	step, sess, q := questionStep(t, c, false)
	parkOnQuestion(t, c, step, sess, q)
	got := mustGet(t, c, step.ID)
	require.NotNil(t, waitOf(got))
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.Empty(t, readyIDs(t, c), "parked")
	c.waitWakes.Take()

	// A full pass with the question open changes nothing.
	c.pollWaits(ctx, prs, threads)
	require.NotNil(t, waitOf(mustGet(t, c, step.ID)))

	_, err := c.answerQuestion(ctx, scope{admin: true, actor: "admin"}, rpc.AnswerParams{ID: q.ID, Text: "approved, go ahead"})
	require.NoError(t, err)
	w := c.waitWakes.Take()
	assert.True(t, w.Subjects[workflow.QuestionSubject(q.ID)], "closing the question wakes its waits")
	c.pollWaitsOn(ctx, prs, threads, w.Subjects)
	got = mustGet(t, c, step.ID)
	assert.Nil(t, waitOf(got))
	assert.Equal(t, sess.ID, got.Holder, "resume hands the step to the parking session")
	assert.Equal(t, []string{step.ID}, readyIDs(t, c))
	cs, err := store.Comments(ctx, c.store, step.ID)
	require.NoError(t, err)
	var bodies []string
	for _, cm := range cs {
		bodies = append(bodies, cm.Body)
	}
	assert.Contains(t, bodies[len(bodies)-1], "question "+q.ID+" closed (answered)")
	assert.Contains(t, bodies, "answer to question "+q.ID+" from admin: approved, go ahead", "the answer stays a comment on the step")
	sf, err := domain.DecodeFields[domain.StepFields](got)
	require.NoError(t, err)
	assert.Equal(t, 0, sf.Failures)
}

// TestWaitQuestionAny (JOB-202): with --any and a PR head change, the
// answer alone clears the wait.
func TestWaitQuestionAny(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	prs.set(recPR, `[[]]`, `[]`)
	step, sess, q := questionStep(t, c, false)
	parkOnQuestion(t, c, step, sess, q, domain.WaitCond{Type: domain.WaitPR, Repo: "acme/widget", PR: 5, State: "head_changed"})
	c.waitWakes.Take()
	c.pollWaits(ctx, prs, threads)
	w := waitOf(mustGet(t, c, step.ID))
	require.NotNil(t, w, "neither holds")
	assert.Equal(t, domain.WaitAny, w.Mode)

	_, err := c.answerQuestion(ctx, scope{admin: true, actor: "admin"}, rpc.AnswerParams{ID: q.ID, Text: "ok"})
	require.NoError(t, err)
	pumpQuestionWake(t, c, prs, threads)
	got := mustGet(t, c, step.ID)
	assert.Nil(t, waitOf(got))
	assert.Equal(t, sess.ID, got.Holder)
}

// TestWaitQuestionDismissed (JOB-202): a question closed without an
// answer (dismissed or cancelled through close, withdrawn by the sweep)
// also clears the wait.
func TestWaitQuestionDismissed(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	admin := scope{admin: true, actor: "admin"}
	for _, resolution := range []string{"dismissed", "cancelled", "withdrawn"} {
		step, sess, q := questionStep(t, c, false)
		parkOnQuestion(t, c, step, sess, q)
		c.waitWakes.Take()
		if resolution == "withdrawn" {
			// The asked ticket going away withdraws the question.
			c.closeDerived(ctx, q, resolutionWithdrawn, "asked ticket closed", true)
		} else {
			_, err := c.closeTicket(ctx, admin, rpc.CloseParams{ID: q.ID, Resolution: resolution})
			require.NoError(t, err)
		}
		pumpQuestionWake(t, c, prs, threads)
		got := mustGet(t, c, step.ID)
		assert.Nil(t, waitOf(got), resolution)
		cs, err := store.Comments(ctx, c.store, step.ID)
		require.NoError(t, err)
		assert.Contains(t, cs[len(cs)-1].Body, "question "+q.ID+" closed ("+resolution+")")
	}
}

// TestWaitQuestionValidate (JOB-202): the id must be a question ticket in
// the caller's project; a question that is already closed is accepted and
// the wait clears on its first evaluation.
func TestWaitQuestionValidate(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	step, sess, q := questionStep(t, c, false)
	add := func(sc scope, id string) error {
		_, err := c.waitAdd(ctx, sc, rpc.WaitAddParams{ID: step.ID, Reason: "q", Conds: []domain.WaitCond{{Type: domain.WaitQuestion, Question: id}}})
		return err
	}

	require.ErrorIs(t, add(admin, ""), domain.ErrInvalid, "no id")
	require.ErrorIs(t, add(admin, "js-nope"), domain.ErrInvalid, "not a ticket")
	require.ErrorIs(t, add(admin, step.ID), domain.ErrInvalid, "a ticket, not a question")
	assert.ErrorContains(t, add(admin, step.ID), "is not a question")
	assert.Nil(t, waitOf(mustGet(t, c, step.ID)), "refused waits park nothing")

	other := mkTicket(t, c, store.NewTicket{
		Project: "other", Kind: domain.KindMessage, Title: "Question: x",
		Fields: json.RawMessage(`{"to":"` + questionTo + `"}`),
		Meta:   json.RawMessage(`{"question":{"ticket":"` + step.ID + `"}}`),
	})
	require.ErrorIs(t, add(sessScope(sess), other.ID), rpc.ErrForbidden, "another project's question")
	require.ErrorIs(t, add(admin, other.ID), rpc.ErrForbidden, "even for admin, the wait is for this ticket's project")
	assert.Nil(t, waitOf(mustGet(t, c, step.ID)))

	_, err := c.answerQuestion(ctx, admin, rpc.AnswerParams{ID: q.ID, Text: "done"})
	require.NoError(t, err)
	c.waitWakes.Take()
	require.NoError(t, add(sessScope(sess), q.ID))
	require.NotNil(t, waitOf(mustGet(t, c, step.ID)))
	c.pollWaits(ctx, prs, threads)
	assert.Nil(t, waitOf(mustGet(t, c, step.ID)), "already closed: clears on the first evaluation")
}

// TestReportWaitingWait (JOB-202): report waiting -q --wait files the
// question and parks the step on it in one call, released without a failed
// attempt; the answer resumes it.
func TestReportWaitingWait(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	step, sess, q := questionStep(t, c, true)
	got := mustGet(t, c, step.ID)
	w := waitOf(got)
	require.NotNil(t, w)
	assert.Equal(t, []domain.WaitCond{{Type: domain.WaitQuestion, Question: q.ID}}, w.Conds)
	assert.True(t, w.Resume)
	assert.Equal(t, sess.ID, w.Session)
	assert.Empty(t, got.Holder, "released")
	assert.Equal(t, domain.StatusOpen, got.Status)
	c.waitWakes.Take() // the park queued a full pass

	_, err := c.answerQuestion(ctx, scope{admin: true, actor: "admin"}, rpc.AnswerParams{ID: q.ID, Text: "yes"})
	require.NoError(t, err)
	pumpQuestionWake(t, c, prs, threads)
	got = mustGet(t, c, step.ID)
	assert.Nil(t, waitOf(got))
	assert.Equal(t, sess.ID, got.Holder)

	// Refusals leave no question behind.
	before, err := c.store.List(ctx, store.Filter{Kind: domain.KindMessage})
	require.NoError(t, err)
	sc := sessScope(sess)
	for _, p := range []rpc.ReportParams{
		{State: rpc.ReportProgress, Note: "x", Wait: true},
		{State: rpc.ReportWaiting, Note: "x", Wait: true},
		{State: rpc.ReportWaiting, Note: "x", Wait: true, Question: "q?", Context: "a\nb", Until: ptr(time.Now().Add(time.Hour))},
	} {
		_, err := c.report(ctx, sc, p)
		require.ErrorIs(t, err, domain.ErrInvalid, "%+v", p)
	}
	after, err := c.store.List(ctx, store.Filter{Kind: domain.KindMessage})
	require.NoError(t, err)
	assert.Len(t, after, len(before))
}

func ptr[T any](v T) *T { return &v }

func graphOf(t *testing.T, c *Controller, id string) rpc.GraphResult {
	t.Helper()
	out, err := c.ticketGraph(t.Context(), scope{admin: true, actor: "admin"}, rpc.GraphParams{ID: id})
	require.NoError(t, err)
	return out.(rpc.GraphResult)
}

func waitRelations(g rpc.GraphResult) []rpc.GraphRelation {
	var out []rpc.GraphRelation
	for _, r := range g.Relations {
		if r.Kind == "wait" {
			out = append(out, r)
		}
	}
	return out
}

// TestGraphWaitEdges (#1091): a parked ticket has a wait edge to its
// target. A run wait points at the run's node, an external wait at an
// external node with its canonical URL. The edge says live or why it
// ended, and survives the wait being gone.
func TestGraphWaitEdges(t *testing.T) {
	t.Parallel()
	c, _, prs, threads := waitController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: []byte(`{"workflow":"w","state":"running"}`)})
	a := mkTicket(t, c, store.NewTicket{Title: "a", Pool: "dev"})
	prs.set(recPR, `[[]]`, recChecks)
	_, err := c.waitAdd(ctx, admin, rpc.WaitAddParams{
		ID: a.ID, Reason: "CI and run", Any: true,
		Conds: []domain.WaitCond{
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Workflow: "ci"},
			{Type: domain.WaitRun, Run: run.ID, State: "done"},
			{Type: domain.WaitLinearState, Thread: "JOB-150", State: "completed"},
			{Type: domain.WaitTime, At: c.now().Add(1)},
		},
	})
	require.NoError(t, err)

	g := graphOf(t, c, a.ID)
	got := map[string]rpc.GraphRelation{}
	for _, r := range waitRelations(g) {
		got[r.To] = r
	}
	require.Len(t, got, 3, "a time condition has nothing to point at")
	runRel := got[run.ID]
	assert.Equal(t, rpc.GraphRelation{From: a.ID, To: run.ID, Kind: "wait", Type: domain.WaitRun, Reason: "CI and run", State: "waiting", Since: runRel.Since}, runRel)
	assert.False(t, runRel.Since.IsZero())
	ext := map[string]rpc.GraphExternal{}
	for _, e := range g.External {
		ext[e.ID] = e
	}
	checks := ext["ext:github.checks:acme/widget PR #5 checks: success (ci)"]
	assert.Equal(t, "https://github.com/acme/widget/pull/5", checks.URL)
	assert.Equal(t, runRel.Since, checks.At)
	linear := ext["ext:linear.state:Linear JOB-150: completed"]
	assert.Equal(t, "Linear JOB-150: completed", linear.Label)
	assert.Empty(t, linear.URL, "no configured workspace covers JOB")
	var nodes []string
	for _, n := range g.Nodes {
		nodes = append(nodes, n.ID)
	}
	assert.ElementsMatch(t, []string{a.ID, run.ID}, nodes, "the run is a node, externals are not")

	// A hand clear leaves the edges, marked cleared.
	_, err = c.waitClear(ctx, admin, rpc.WaitClearParams{ID: a.ID, Reason: "not needed"})
	require.NoError(t, err)
	assert.Nil(t, waitOf(mustGet(t, c, a.ID)))
	for _, r := range waitRelations(graphOf(t, c, a.ID)) {
		assert.Equal(t, "cleared", r.State, r.To)
	}

	// A new wait on the same target replaces the cleared edge. The head
	// moving invalidates it.
	_, err = c.waitAdd(ctx, admin, rpc.WaitAddParams{
		ID: a.ID, Reason: "approval",
		Conds: []domain.WaitCond{{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob", Head: "aaaa1111bbbb"}},
	})
	require.NoError(t, err)
	prs.set(`{"state":"open","merged":false,"head":{"sha":"cccc2222"}}`, `[[]]`, `[]`)
	c.pollWaits(ctx, prs, threads)
	require.Nil(t, waitOf(mustGet(t, c, a.ID)))
	states := map[string]string{}
	for _, r := range waitRelations(graphOf(t, c, a.ID)) {
		states[r.Type+" "+r.Reason] = r.State
	}
	assert.Equal(t, "invalidated", states["github.review approval"])
	assert.Equal(t, "cleared", states["run CI and run"])

	// A wait that is met says so.
	b := mkTicket(t, c, store.NewTicket{Title: "b", Pool: "dev"})
	_, err = c.waitAdd(ctx, admin, rpc.WaitAddParams{
		ID: b.ID, Reason: "merge",
		Conds: []domain.WaitCond{{Type: domain.WaitPR, Repo: "acme/widget", PR: 5, State: "merged"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "waiting", waitRelations(graphOf(t, c, b.ID))[0].State)
	prs.set(`{"state":"closed","merged":true,"head":{"sha":"cccc2222"}}`, `[[]]`, `[]`)
	c.pollWaits(ctx, prs, threads)
	require.Nil(t, waitOf(mustGet(t, c, b.ID)))
	rels := waitRelations(graphOf(t, c, b.ID))
	require.Len(t, rels, 1)
	assert.Equal(t, "met", rels[0].State)
}
