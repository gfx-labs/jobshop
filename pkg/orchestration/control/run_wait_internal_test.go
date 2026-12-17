package control

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

var recReviews = []github.Review{
	{Login: "bob", State: "APPROVED", Commit: "0000old", At: time.Date(2026, 11, 3, 8, 1, 0, 0, time.UTC)},
	{Login: "bob", State: "APPROVED", Commit: "aaaa1111bbbb", At: time.Date(2026, 11, 3, 8, 5, 0, 0, time.UTC)},
}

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

func waitAdmin() scope { return scope{admin: true, actor: "admin", project: "js"} }

func pollWaits(t *testing.T, c *Controller, wh workflow.WaitHost) {
	t.Helper()
	c.waits.Reconcile(t.Context(), wh, workflow.Pending{All: true})
}

func lastCommentBody(t *testing.T, c *Controller, id string) string {
	t.Helper()
	cs := mustComments(t, c, id)
	require.NotEmpty(t, cs)
	return cs[len(cs)-1].Body
}

func readyIDs(t *testing.T, c *Controller) []string {
	t.Helper()
	ts := mustList(t, c, store.Filter{Project: "js", Ready: true})
	var ids []string
	for _, x := range ts {
		ids = append(ids, x.ID)
	}
	return ids
}

func questionStep(t *testing.T, c *Controller) (step, sess, q domain.Ticket) {
	t.Helper()
	run := storetest.CreateRun(t, c.store, "w", domain.RunRunning, nil)
	step = mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "await", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"await","index":0,"retries":3,"failures":0}`),
	})
	sess = mkSession(t, c)
	mustClaim(t, c, step.ID, sess.ID)
	q = mkTicket(t, c, store.NewTicket{
		Kind: domain.KindMessage, Title: "Question: approve?",
		Labels: []string{attention.NeedsHumanLabel, attention.QuestionLabel},
		Fields: json.RawMessage(`{"to":"` + question.To + `","from":"` + sess.ID + `"}`),
		Meta:   json.RawMessage(`{"question":{"ticket":"` + step.ID + `","session":"` + sess.ID + `"}}`),
	})
	return step, sess, q
}

func parkOnQuestion(t *testing.T, c *Controller, step, sess, q domain.Ticket, conds ...domain.WaitCond) {
	t.Helper()
	_, err := c.waitAdd(t.Context(), sessScope(sess), rpc.WaitAddParams{
		ID:     step.ID,
		Conds:  append([]domain.WaitCond{{Type: domain.WaitQuestion, Question: q.ID}}, conds...),
		Any:    len(conds) > 0,
		Resume: true,
		Reason: "sign-off " + q.ID,
	})
	require.NoError(t, err)
}

func pumpTargetedWake(t *testing.T, c *Controller, wh workflow.WaitHost) workflow.Pending {
	t.Helper()
	w := c.waits.Take()
	require.False(t, w.All)
	c.waits.Reconcile(t.Context(), wh, w)
	return w
}

func TestWaitChecksCancelledPR(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	park := func() domain.Ticket {
		tk := devTask(t, c, "ci")
		_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
			ID: tk.ID, Reason: "CI", Any: true,
			Conds: []domain.WaitCond{
				{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"},
				{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "failure"},
			},
		})
		require.NoError(t, err)
		return tk
	}

	a := park()
	prs.set(recPR, nil, `[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pending"}]`)
	pollWaits(t, c, wh)
	require.NotNil(t, waitOf(mustGet(t, c, a.ID)), "cancelled with another check pending: keep waiting")

	prs.set(recPR, nil, `[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pass"},{"name":"ui","bucket":"skipping"}]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, a.ID)))
	assert.Contains(t, lastCommentBody(t, c, a.ID), "invalidated: checks cancelled on aaaa111: go")

	b := park()
	prs.set(recPR, nil, `[{"name":"go","bucket":"fail"},{"name":"nix","bucket":"cancel"}]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, b.ID)))
	assert.Contains(t, lastCommentBody(t, c, b.ID), "condition met: checks failed on aaaa111: go")
}

func TestWaitChecksWorkflow(t *testing.T) {
	t.Parallel()
	run := func(id int, name, file, status, conclusion string) string {
		conc := "null"
		if conclusion != "" {
			conc = `"` + conclusion + `"`
		}
		return fmt.Sprintf(`{"id":%d,"name":%q,"path":".github/workflows/%s","status":%q,"conclusion":%s}`, id, name, file, status, conc)
	}
	list := func(rs ...string) string {
		return `{"workflow_runs":[` + strings.Join(rs, ",") + `]}`
	}
	release := run(9, "release", "release.yml", "completed", "success")

	for _, tc := range []struct {
		name     string
		workflow string
		state    string
		runs     string
		met      bool
		invalid  bool
		note     string
	}{
		{"none yet", "ci", "success", list(release), false, false, "ci not started on aaaa111"},
		{"queued", "ci", "success", list(release, run(10, "ci", "ci.yml", "queued", "")), false, false, "ci in progress on aaaa111"},
		{"in progress", "ci", "failure", list(release, run(10, "ci", "ci.yml", "in_progress", "")), false, false, "ci in progress on aaaa111"},
		{"success", "ci", "success", list(release, run(10, "ci", "ci.yml", "completed", "success")), true, false, "ci green on aaaa111"},
		{"success, failure wait", "ci", "failure", list(run(10, "ci", "ci.yml", "completed", "success")), false, false, "ci green on aaaa111"},
		{"failure", "ci", "failure", list(release, run(10, "ci", "ci.yml", "completed", "failure")), true, false, "ci failed on aaaa111"},
		{"failure, success wait", "ci", "success", list(run(10, "ci", "ci.yml", "completed", "failure")), false, false, "ci failed on aaaa111"},
		{"cancelled", "ci", "success", list(release, run(10, "ci", "ci.yml", "completed", "cancelled")), false, true, "ci cancelled on aaaa111"},
		{"cancelled, failure wait", "ci", "failure", list(run(10, "ci", "ci.yml", "completed", "cancelled")), false, true, "ci cancelled on aaaa111"},
		{"newest run wins", "ci", "success", list(run(10, "ci", "ci.yml", "completed", "cancelled"), run(11, "ci", "ci.yml", "completed", "success")), true, false, "ci green on aaaa111"},
		{"rerun of a failed run", "ci", "success", list(run(12, "ci", "ci.yml", "in_progress", ""), run(11, "ci", "ci.yml", "completed", "failure")), false, false, "ci in progress on aaaa111"},
		{"matched by file", "ci.yml", "success", list(run(10, "ci", "ci.yml", "completed", "success")), true, false, "ci.yml green on aaaa111"},
		{"matched by path", ".github/workflows/ci.yml", "success", list(run(10, "ci", "ci.yml", "completed", "success")), true, false, ".github/workflows/ci.yml green on aaaa111"},
		{"name case-insensitive", "ci", "success", list(release, run(10, "CI", "build.yml", "completed", "success")), true, false, "ci green on aaaa111"},
		{"matched by file stem", "ci", "success", list(release, run(10, "Build and test", "ci.yml", "completed", "success")), true, false, "ci green on aaaa111"},
		{"file case-insensitive", "CI.yml", "success", list(run(10, "Build", "ci.yml", "completed", "success")), true, false, "CI.yml green on aaaa111"},
		{"other workflow does not match", "ci", "success", list(release, run(10, "lint", "lint.yml", "completed", "success")), false, false, "ci not started on aaaa111"},
	} {
		for _, form := range []string{"sha", "pr"} {
			t.Run(tc.name+"/"+form, func(t *testing.T) {
				t.Parallel()
				c, _, prs, ths := waitController(t)
				cond := domain.WaitCond{Type: domain.WaitChecks, Repo: "acme/widget", State: tc.state, Workflow: tc.workflow}
				head := "aaaa1111"
				if form == "pr" {
					head = "aaaa1111bbbb"
					cond.PR = 5
					prs.set(recPR, nil, `[{"name":"go","bucket":"pass"}]`)
				} else {
					cond.SHA = head
				}
				prs.runs[head] = tc.runs
				tk := devTask(t, c, "ci")
				_, err := c.waitAdd(t.Context(), waitAdmin(), rpc.WaitAddParams{ID: tk.ID, Reason: "CI", Conds: []domain.WaitCond{cond}})
				require.NoError(t, err)
				pollWaits(t, c, c.waitHost(prs, ths))
				w := waitOf(mustGet(t, c, tk.ID))
				if tc.met || tc.invalid {
					assert.Nil(t, w, "wait ended")
					body := lastCommentBody(t, c, tk.ID)
					assert.Contains(t, body, tc.note)
					if tc.invalid {
						assert.Contains(t, body, "invalidated:")
					} else {
						assert.Contains(t, body, "condition met:")
					}
					return
				}
				require.NotNil(t, w, "wait keeps waiting")
				assert.False(t, w.Conds[0].Met)
				assert.Contains(t, w.Conds[0].Note, tc.note)
			})
		}
	}
}

func TestWaitChecksCommit(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	park := func() domain.Ticket {
		tk := devTask(t, c, "post-merge")
		_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
			ID: tk.ID, Reason: "master CI", Any: true,
			Conds: []domain.WaitCond{
				{Type: domain.WaitChecks, Repo: "acme/widget", SHA: "aaaa1111", State: "success"},
				{Type: domain.WaitChecks, Repo: "acme/widget", SHA: "aaaa1111", State: "failure"},
			},
		})
		require.NoError(t, err)
		return tk
	}
	set := func(cs string) { prs.checks["acme/widget#0"] = cs }

	a := park()
	set(`[{"name":"nix","bucket":"skipping"},{"name":"upload","bucket":"skipping"},{"name":"ci (workflow)","bucket":"pending"}]`)
	pollWaits(t, c, wh)
	require.NotNil(t, waitOf(mustGet(t, c, a.ID)))
	set(`[{"name":"nix","bucket":"skipping"},{"name":"upload","bucket":"skipping"}]`)
	pollWaits(t, c, wh)
	require.NotNil(t, waitOf(mustGet(t, c, a.ID)), "skipped checks alone are not green")

	set(`[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pending"},{"name":"release-please","bucket":"pass"}]`)
	pollWaits(t, c, wh)
	require.NotNil(t, waitOf(mustGet(t, c, a.ID)), "a cancelled check is not a failure")

	set(`[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pass"},{"name":"ci (workflow)","bucket":"cancel"}]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, a.ID)))
	assert.Contains(t, lastCommentBody(t, c, a.ID), "invalidated: checks cancelled on aaaa111: go, ci (workflow)")

	b := park()
	set(`[{"name":"go","bucket":"fail"},{"name":"nix","bucket":"cancel"}]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, b.ID)))
	assert.Contains(t, lastCommentBody(t, c, b.ID), "condition met: checks failed on aaaa111: go")

	d := park()
	set(`[{"name":"go","bucket":"pass"},{"name":"upload","bucket":"skipping"},{"name":"ci (workflow)","bucket":"pass"}]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, d.ID)))
	assert.Contains(t, lastCommentBody(t, c, d.ID), "condition met: checks green on aaaa111")
}

func TestWaitChecksCheckName(t *testing.T) {
	t.Parallel()
	const mixed = `[{"name":"go","bucket":"pass"},{"name":"nix","bucket":"pending"},{"name":"lint","bucket":"fail"}]`
	const matrix = `[{"name":"go (1.27)","bucket":"pass"},{"name":"go (1.26)","bucket":"pass"},{"name":"nix","bucket":"pending"}]`
	const matrixOpen = `[{"name":"go (1.27)","bucket":"pass"},{"name":"go (1.26)","bucket":"pending"}]`
	for _, tc := range []struct {
		name   string
		check  string
		state  string
		checks string
		met    bool
		note   string
	}{
		{"pass clears success", "go", "success", mixed, true, "go green on aaaa111"},
		{"pending stays parked", "nix", "success", mixed, false, "nix green on aaaa111"},
		{"fail clears failure", "lint", "failure", mixed, true, "lint failed on aaaa111"},
		{"other failure ignored", "go", "failure", mixed, false, "go failed on aaaa111"},
		{"not reported", "missing", "success", mixed, false, "missing not reported on aaaa111"},
		{"not reported, failure wait", "missing", "failure", mixed, false, "missing not reported on aaaa111"},
		{"glob over a matrix", "go (*)", "success", matrix, true, "go (*) green on aaaa111"},
		{"glob with one pending", "go (*)", "success", matrixOpen, false, "go (*) green on aaaa111"},
		{"glob does not match plain name", "go (*)", "success", mixed, false, "go (*) not reported on aaaa111"},
	} {
		for _, form := range []string{"sha", "pr"} {
			t.Run(tc.name+"/"+form, func(t *testing.T) {
				t.Parallel()
				c, _, prs, ths := waitController(t)
				cond := domain.WaitCond{Type: domain.WaitChecks, Repo: "acme/widget", State: tc.state, Check: tc.check}
				if form == "pr" {
					cond.PR = 5
					prs.set(recPR, nil, tc.checks)
				} else {
					cond.SHA = "aaaa1111"
					prs.checks["acme/widget#0"] = tc.checks
				}
				tk := devTask(t, c, "ci")
				_, err := c.waitAdd(t.Context(), waitAdmin(), rpc.WaitAddParams{ID: tk.ID, Reason: "CI", Conds: []domain.WaitCond{cond}})
				require.NoError(t, err)
				pollWaits(t, c, c.waitHost(prs, ths))
				w := waitOf(mustGet(t, c, tk.ID))
				if tc.met {
					assert.Nil(t, w, "wait ended")
					assert.Contains(t, lastCommentBody(t, c, tk.ID), "condition met: "+tc.note)
					return
				}
				require.NotNil(t, w, "wait keeps waiting")
				assert.False(t, w.Conds[0].Met)
				assert.Contains(t, w.Conds[0].Note, tc.note)
			})
		}
	}
}

func TestWaitChecksCheckCancelled(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	prs.set(recPR, nil, `[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pending"}]`)
	tk := devTask(t, c, "ci")
	_, err := c.waitAdd(t.Context(), waitAdmin(), rpc.WaitAddParams{
		ID: tk.ID, Reason: "CI",
		Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Check: "go", Required: true}},
	})
	require.NoError(t, err)
	pollWaits(t, c, c.waitHost(prs, ths))
	assert.Nil(t, waitOf(mustGet(t, c, tk.ID)))
	assert.Contains(t, lastCommentBody(t, c, tk.ID), "invalidated: go cancelled on aaaa111: go")
}

func TestWaitApprovalAndChecks(t *testing.T) {
	t.Parallel()
	c, clk, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	sess := mkSession(t, c)
	run := storetest.CreateRun(t, c.store, "w", domain.RunRunning, nil)
	step := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "review", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"review","index":0,"retries":3,"failures":0}`),
	})
	mustClaim(t, c, step.ID, sess.ID)

	prs.set(recPR, nil, recChecks)
	_, err := c.waitAdd(ctx, sessScope(sess), rpc.WaitAddParams{
		Conds: []domain.WaitCond{
			{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob"},
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Required: true},
		},
		Reason: "needs bob's approval", Owner: "bob", Resume: true,
	})
	require.NoError(t, err)
	got := mustGet(t, c, step.ID)
	assert.Equal(t, domain.StatusOpen, got.Status)
	sf, err := domain.DecodeFields[domain.StepFields](got)
	require.NoError(t, err)
	assert.Equal(t, 0, sf.Failures, "parking is not a failed attempt")
	assert.Empty(t, readyIDs(t, c))
	_, _, err = c.store.ClaimNext(ctx, store.ClaimNext{Project: "js", Pool: "dev", Holder: sess.ID, Lease: time.Hour})
	require.ErrorIs(t, err, domain.ErrNoWork, "a waiting ticket cannot be claimed")

	pollWaits(t, c, wh)
	w := waitOf(mustGet(t, c, step.ID))
	require.NotNil(t, w)
	assert.Equal(t, "aaaa1111bbbb", w.Conds[0].Head, "head recorded on first evaluation")

	clk.advance(time.Minute)
	prs.set(recPR, recReviews, recChecks)
	pollWaits(t, c, wh)
	w = waitOf(mustGet(t, c, step.ID))
	require.NotNil(t, w)
	assert.True(t, w.Conds[0].Met)
	assert.False(t, w.Conds[1].Met)

	prs.set(recPR, recReviews, `[{"name":"build","bucket":"pass"},{"name":"lint","bucket":"pass"}]`)
	pollWaits(t, c, wh)
	got = mustGet(t, c, step.ID)
	assert.Nil(t, waitOf(got))
	assert.Equal(t, sess.ID, got.Holder, "resume pre-assigns the parking session")
	assert.Equal(t, []string{step.ID}, readyIDs(t, c))
	assert.Contains(t, lastCommentBody(t, c, step.ID), "wants APPROVED by bob on aaaa111, observed APPROVED")
}

func TestWaitHeadMoved(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	a := devTask(t, c, "a")
	b := devTask(t, c, "b")
	prs.set(recPR, nil, `[]`)
	_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "approval",
		Conds: []domain.WaitCond{{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob", Head: "aaaa1111bbbb"}},
	})
	require.NoError(t, err)
	_, err = c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
		ID: b.ID, Reason: "merge",
		Conds: []domain.WaitCond{{Type: domain.WaitPR, Repo: "acme/widget", PR: 5, State: "merged"}},
	})
	require.NoError(t, err)
	pollWaits(t, c, wh)
	assert.Equal(t, 1, prs.calls, "one PR fetch per pass")
	assert.Empty(t, readyIDs(t, c))

	prs.set(`{"state":"open","merged":false,"head":{"sha":"cccc2222"}}`, nil, `[]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, a.ID)))
	assert.Contains(t, lastCommentBody(t, c, a.ID), "invalidated: acme/widget#5 head moved aaaa111 -> cccc222")
	assert.NotNil(t, waitOf(mustGet(t, c, b.ID)))

	prs.set(`{"state":"closed","merged":true,"head":{"sha":"cccc2222"}}`, nil, `[]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, b.ID)))
	assert.ElementsMatch(t, []string{a.ID, b.ID}, readyIDs(t, c))
}

func TestWaitChecksConflicting(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	a := devTask(t, c, "a")
	prs.set(`{"state":"open","merged":false,"mergeable":null,"head":{"sha":"aaaa1111bbbb"}}`, nil, `[]`)
	_, err := c.waitAdd(t.Context(), waitAdmin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "ci",
		Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"}},
	})
	require.NoError(t, err)
	pollWaits(t, c, wh)
	assert.NotNil(t, waitOf(mustGet(t, c, a.ID)))

	prs.set(`{"state":"open","merged":false,"mergeable":false,"mergeable_state":"dirty","head":{"sha":"aaaa1111bbbb"}}`, nil, `[]`)
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, a.ID)))
	assert.Contains(t, lastCommentBody(t, c, a.ID), "invalidated: acme/widget#5 conflicts with its base")
}

func TestWaitTimeoutAndReply(t *testing.T) {
	t.Parallel()
	c, clk, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	a := devTask(t, c, "a")
	timeout := clk.now().Add(time.Hour)
	_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "reply from alice", Owner: "alice", Timeout: &timeout,
		Conds: []domain.WaitCond{{Type: domain.WaitReply, Thread: "acme/widget#7", From: "alice"}},
	})
	require.NoError(t, err)
	b := devTask(t, c, "b")
	_, err = c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
		ID: b.ID, Reason: "recheck tomorrow",
		Conds: []domain.WaitCond{{Type: domain.WaitTime, At: clk.now().Add(2 * time.Hour)}},
	})
	require.NoError(t, err)

	pollWaits(t, c, wh)
	assert.NotContains(t, mustGet(t, c, a.ID).Labels, attention.NeedsHumanLabel)

	clk.advance(90 * time.Minute)
	ths.add("acme/widget#7", github.Comment{Author: "mallory", Body: "not alice", At: clk.now()})
	pollWaits(t, c, wh)
	pollWaits(t, c, wh)
	got := mustGet(t, c, a.ID)
	assert.Contains(t, got.Labels, attention.NeedsHumanLabel)
	assert.True(t, waitOf(got).TimedOut)
	assert.Len(t, mustComments(t, c, a.ID), 1, "timeout noted once")

	clk.advance(time.Hour)
	ths.add("acme/widget#7", github.Comment{Author: "Alice", Body: "go ahead", At: clk.now()})
	pollWaits(t, c, wh)
	got = mustGet(t, c, a.ID)
	assert.Nil(t, waitOf(got))
	assert.NotContains(t, got.Labels, attention.NeedsHumanLabel)
	assert.Nil(t, waitOf(mustGet(t, c, b.ID)), "time passed")

	list, err := c.waitList(ctx, waitAdmin(), rpc.WaitListParams{})
	require.NoError(t, err)
	assert.Empty(t, list)
}

func TestWaitNextTime(t *testing.T) {
	t.Parallel()
	c, clk, prs, ths := waitController(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	at := clk.now().Add(30 * time.Second)
	tk := devTask(t, c, "t")
	_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{ID: tk.ID, Reason: "later", Conds: []domain.WaitCond{{Type: domain.WaitTime, At: at}}})
	require.NoError(t, err)
	c.waits.Take()

	cleared := make(chan struct{})
	wh := c.waitHost(prs, ths)
	wh.Apply = func(ctx context.Context, t domain.Ticket, w *domain.Wait, d workflow.Decision) error {
		err := c.applyWait(ctx, t, w, d)
		if err == nil && d.Clear {
			close(cleared)
			cancel()
		}
		return err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.waits.Run(ctx, wh)
	}()

	require.True(t, clk.WaitFor(1, t.Context().Done()))
	require.NotNil(t, waitOf(mustGet(t, c, tk.ID)))
	clk.advance(30 * time.Second)
	<-cleared
	<-done
	assert.Nil(t, waitOf(mustGet(t, c, tk.ID)), "time condition clears before the poll interval")
}

func TestWaitStaleSnapshot(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tk := devTask(t, c, "ci")
	prs.set(recPR, nil, `[{"name":"go","bucket":"pass"}]`)
	park := func(reason string) {
		_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
			ID: tk.ID, Reason: reason,
			Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"}},
		})
		require.NoError(t, err)
	}
	park("first")
	c.waits.Take()

	wh := c.waitHost(prs, ths)
	wh.Apply = func(ctx context.Context, snapshot domain.Ticket, w *domain.Wait, d workflow.Decision) error {
		if w.Reason == "first" {
			_, err := c.waitClear(ctx, waitAdmin(), rpc.WaitClearParams{ID: tk.ID, Reason: "by hand"})
			require.NoError(t, err)
			park("second")
			require.ErrorIs(t, c.applyWait(ctx, snapshot, w, d), domain.ErrConflict)
			return nil
		}
		require.Equal(t, "second", w.Reason, "the newer wait is untouched")
		defer cancel()
		return c.applyWait(ctx, snapshot, w, d)
	}
	c.waits.Run(ctx, wh)
	assert.Nil(t, waitOf(mustGet(t, c, tk.ID)), "the wake during the pass triggers a fresh evaluation without a timer")
}

func TestWaitEventKinds(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	c.opt.Commit = "dddd0000"
	lin := &fakeLinearWait{is: map[string]linear.Context{}}
	wh := c.waitHostWith(prs, lin, threads.Replies{E: c.threadEngine(), Src: ths})
	ctx := t.Context()
	lin.set("ENG-1", "In Progress", "started", "Blocked")

	run := storetest.CreateRun(t, c.store, "w", domain.RunRunning, nil)
	park := func(title string, cd domain.WaitCond) domain.Ticket {
		tk := devTask(t, c, title)
		_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{ID: tk.ID, Reason: title, Conds: []domain.WaitCond{cd}})
		require.NoError(t, err)
		return tk
	}
	tag := park("tag", domain.WaitCond{Type: domain.WaitTag, Repo: "acme/widget", Tag: "v1.2.3"})
	dep := park("deploy", domain.WaitCond{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "aaaa1111"})
	rn := park("run", domain.WaitCond{Type: domain.WaitRun, Run: run.ID, State: "done"})
	st := park("state", domain.WaitCond{Type: domain.WaitLinearState, Thread: "ENG-1", State: "done"})
	lb := park("label", domain.WaitCond{Type: domain.WaitLinearLabel, Thread: "ENG-1", Label: "blocked", Absent: true})

	prs.issues["compare:aaaa1111...dddd0000"] = "behind"
	pollWaits(t, c, wh)
	assert.Empty(t, readyIDs(t, c), "nothing holds yet")
	assert.Equal(t, "deployed dddd000 does not contain aaaa111 yet", waitOf(mustGet(t, c, dep.ID)).Conds[0].Note)
	assert.Equal(t, "tag v1.2.3 not pushed to acme/widget yet", waitOf(mustGet(t, c, tag.ID)).Conds[0].Note)

	prs.issues["tag:acme/widget@v1.2.3"] = ""
	prs.issues["compare:aaaa1111...dddd0000"] = "ahead"
	pollWaits(t, c, wh)
	assert.ElementsMatch(t, []string{tag.ID, dep.ID}, readyIDs(t, c))
	assert.Contains(t, lastCommentBody(t, c, dep.ID), "deployed dddd000 contains aaaa111")

	_, err := c.store.Update(ctx, "controller", run.ID, store.Update{Fields: json.RawMessage(`{"workflow":"w","state":"done"}`)})
	require.NoError(t, err)
	lin.set("ENG-1", "Done", "completed", "Blocked")
	pollWaits(t, c, wh)
	assert.ElementsMatch(t, []string{tag.ID, dep.ID, rn.ID, st.ID}, readyIDs(t, c), "state matches the type, case-insensitive")
	assert.NotNil(t, waitOf(mustGet(t, c, lb.ID)), "label still present")

	lin.set("ENG-1", "Done", "completed")
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, lb.ID)))
}

func TestWaitRunCancelled(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	ctx := t.Context()
	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "dep", Fields: json.RawMessage(`{"workflow":"w","state":"cancelled"}`),
	})
	a := devTask(t, c, "a")
	b := devTask(t, c, "b")
	for id, state := range map[string]string{a.ID: "done", b.ID: "closed"} {
		_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{ID: id, Reason: "dep", Conds: []domain.WaitCond{{Type: domain.WaitRun, Run: run.ID, State: state}}})
		require.NoError(t, err)
	}
	pollWaits(t, c, c.waitHost(prs, ths))
	assert.Contains(t, lastCommentBody(t, c, a.ID), "invalidated: run "+run.ID+" was cancelled")
	assert.Contains(t, lastCommentBody(t, c, b.ID), "condition met: run "+run.ID+" ended (cancelled)")
}

func TestWaitDeployNoCommit(t *testing.T) {
	t.Parallel()
	c, _, _, _ := waitController(t)
	a := devTask(t, c, "a")
	_, err := c.waitAdd(t.Context(), waitAdmin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "deploy",
		Conds: []domain.WaitCond{{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "aaaa1111"}},
	})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.ErrorContains(t, err, "reports no build commit")
}

func TestWaitLabel(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	tk := devTask(t, c, "proposal")
	_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
		ID: tk.ID, Reason: "approval",
		Conds: []domain.WaitCond{{Type: domain.WaitLabel, Repo: "acme/app", Issue: 56, Label: "target"}},
	})
	require.NoError(t, err)

	prs.issues["acme/app#56"] = `{"number":56,"state":"open","labels":[{"name":"proposed"}]}`
	pollWaits(t, c, wh)
	require.NotNil(t, waitOf(mustGet(t, c, tk.ID)), "still proposed")

	prs.issues["acme/app#56"] = `{"number":56,"state":"open","labels":[{"name":"target"}]}`
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, tk.ID)), "labeled target")

	is, err := github.ParseIssue([]byte(`{"number":56,"state":"closed","state_reason":"not_planned","labels":[{"name":"proposed"}]}`))
	require.NoError(t, err)
	assert.Equal(t, "closed", is.State)
	require.Error(t, (&domain.Wait{Reason: "x", Conds: []domain.WaitCond{{Type: domain.WaitLabel, Repo: "acme/app"}}}).Validate(), "issue and label required")
}

// TestWaitWakeTargeted (#679): a wake for one PR evaluates only the
// waits on it; a run state change wakes the waits on that run.
func TestWaitWakeTargeted(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()

	green := `[{"name":"build","bucket":"pass"}]`
	prs.set(recPR, nil, green)
	prs.mu.Lock()
	prs.pr["acme/widget#6"], prs.checks["acme/widget#6"] = recPR, green
	prs.mu.Unlock()

	park := func(n int) domain.Ticket {
		tk := devTask(t, c, "t")
		_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{
			ID: tk.ID, Reason: "ci",
			Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: n, State: "success"}},
		})
		require.NoError(t, err)
		return tk
	}
	five, six := park(5), park(6)
	c.waits.Take()

	c.waits.Items([]domain.InboxItem{{Source: "github", RepoOrTeam: "Acme/Widget", Number: 5}})
	w := c.waits.Take()
	assert.False(t, w.All)
	c.waits.Reconcile(ctx, wh, w)
	assert.Nil(t, waitOf(mustGet(t, c, five.ID)), "PR 5's wait evaluated and cleared")
	assert.NotNil(t, waitOf(mustGet(t, c, six.ID)), "PR 6's wait not evaluated")

	run := storetest.CreateRun(t, c.store, "w", domain.RunRunning, nil)
	f, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	_, err = c.setRunState(ctx, "controller", run, f, domain.RunDone, "")
	require.NoError(t, err)
	assert.True(t, c.waits.Take().Subjects[workflow.RunSubject(run.ID)], "run state change wakes its waits")

	c.waits.Items([]domain.InboxItem{{Source: "github", RepoOrTeam: "acme/widget"}})
	assert.True(t, c.waits.Take().Subjects[workflow.RepoSubject("acme/widget")], "an event with no number names the repo")

	c.waits.Items([]domain.InboxItem{{Source: "generic"}})
	assert.True(t, c.waits.Take().All, "an item with no subject wakes a full pass")
}

// TestWaitQuestionAnswered (JOB-202): a step parks on its question with
// resume; closing the question answered wakes the wait at once, clears it
// and hands the step back to the parking session with zero failures.
func TestWaitQuestionAnswered(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	step, sess, q := questionStep(t, c)
	parkOnQuestion(t, c, step, sess, q)

	got := mustGet(t, c, step.ID)
	require.NotNil(t, waitOf(got))
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.Empty(t, readyIDs(t, c), "parked")
	c.waits.Take()

	// A full pass with the question open changes nothing.
	pollWaits(t, c, wh)
	require.NotNil(t, waitOf(mustGet(t, c, step.ID)))

	closed, err := store.Close(ctx, c.store, "admin", q.ID, nil, question.Resolution)
	require.NoError(t, err)
	c.wakeQuestionClosed(closed)
	w := pumpTargetedWake(t, c, wh)
	assert.True(t, w.Subjects[workflow.QuestionSubject(q.ID)], "closing the question wakes its waits")

	got = mustGet(t, c, step.ID)
	assert.Nil(t, waitOf(got))
	assert.Equal(t, sess.ID, got.Holder, "resume hands the step to the parking session")
	assert.Equal(t, []string{step.ID}, readyIDs(t, c))
	assert.Contains(t, lastCommentBody(t, c, step.ID), "question "+q.ID+" closed (answered)")
	sf, err := domain.DecodeFields[domain.StepFields](got)
	require.NoError(t, err)
	assert.Equal(t, 0, sf.Failures)
}

// TestWaitQuestionAny (JOB-202): with --any and a PR head change, the
// answer alone clears the wait.
func TestWaitQuestionAny(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	prs.set(recPR, nil, `[]`)
	step, sess, q := questionStep(t, c)
	parkOnQuestion(t, c, step, sess, q, domain.WaitCond{Type: domain.WaitPR, Repo: "acme/widget", PR: 5, State: "head_changed"})
	c.waits.Take()

	pollWaits(t, c, wh)
	w := waitOf(mustGet(t, c, step.ID))
	require.NotNil(t, w, "neither holds")
	assert.Equal(t, domain.WaitAny, w.Mode)

	closed, err := store.Close(ctx, c.store, "admin", q.ID, nil, question.Resolution)
	require.NoError(t, err)
	c.wakeQuestionClosed(closed)
	pumpTargetedWake(t, c, wh)

	got := mustGet(t, c, step.ID)
	assert.Nil(t, waitOf(got))
	assert.Equal(t, sess.ID, got.Holder)
}

// TestWaitQuestionDismissed (JOB-202): a question closed without an
// answer (dismissed or cancelled through close, withdrawn by closeDerived)
// also clears the wait.
func TestWaitQuestionDismissed(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()

	for _, resolution := range []string{"dismissed", "cancelled", resolutionWithdrawn} {
		step, sess, q := questionStep(t, c)
		parkOnQuestion(t, c, step, sess, q)
		c.waits.Take()

		if resolution == resolutionWithdrawn {
			c.closeDerived(ctx, q, resolutionWithdrawn, "asked ticket closed", true)
		} else {
			closed, err := store.Close(ctx, c.store, "admin", q.ID, nil, resolution)
			require.NoError(t, err)
			c.wakeQuestionClosed(closed)
		}
		pumpTargetedWake(t, c, wh)

		got := mustGet(t, c, step.ID)
		assert.Nil(t, waitOf(got), resolution)
		assert.Contains(t, lastCommentBody(t, c, step.ID), "question "+q.ID+" closed ("+resolution+")")
	}
}

// TestWaitQuestionValidate (JOB-202): the id must be a question ticket in
// the ticket's project; a question that is already closed is accepted and
// the wait clears on its first evaluation.
func TestWaitQuestionValidate(t *testing.T) {
	t.Parallel()
	c, _, prs, ths := waitController(t)
	wh := c.waitHost(prs, ths)
	ctx := t.Context()
	step, sess, q := questionStep(t, c)
	add := func(sc scope, id string) error {
		_, err := c.waitAdd(ctx, sc, rpc.WaitAddParams{
			ID: step.ID, Reason: "q",
			Conds: []domain.WaitCond{{Type: domain.WaitQuestion, Question: id}},
		})
		return err
	}

	require.ErrorIs(t, add(waitAdmin(), ""), domain.ErrInvalid, "no id")
	require.ErrorIs(t, add(waitAdmin(), "js-nope"), domain.ErrInvalid, "not a ticket")
	require.ErrorIs(t, add(waitAdmin(), step.ID), domain.ErrInvalid, "a ticket, not a question")
	assert.ErrorContains(t, add(waitAdmin(), step.ID), "is not a question")
	assert.Nil(t, waitOf(mustGet(t, c, step.ID)), "refused waits park nothing")

	other := mkTicket(t, c, store.NewTicket{
		Project: "other", Kind: domain.KindMessage, Title: "Question: x",
		Fields: json.RawMessage(`{"to":"` + question.To + `"}`),
		Meta:   json.RawMessage(`{"question":{"ticket":"` + step.ID + `"}}`),
	})
	require.ErrorIs(t, add(sessScope(sess), other.ID), rpc.ErrForbidden, "another project's question")
	require.ErrorIs(t, add(waitAdmin(), other.ID), rpc.ErrForbidden, "even for admin, the wait is for this ticket's project")
	assert.Nil(t, waitOf(mustGet(t, c, step.ID)))

	mustClose(t, c, "admin", q.ID, question.Resolution)
	require.NoError(t, add(sessScope(sess), q.ID))
	require.NotNil(t, waitOf(mustGet(t, c, step.ID)))
	pollWaits(t, c, wh)
	assert.Nil(t, waitOf(mustGet(t, c, step.ID)), "already closed: clears on the first evaluation")
}

// TestLinearOutageWaits (JOB-118): while Linear hangs, a wait pass still
// clears the non-Linear waits, sends one request for the identity (the
// rest back off), and logs one WARN for the outage and no per-wait
// error. When Linear answers again after the backoff, the Linear waits
// resolve and the recovery is logged once.
func TestLinearOutageWaits(t *testing.T) {
	t.Parallel()
	var hang atomic.Bool
	var reqs atomic.Int32
	hang.Store(true)
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.Add(1)
		// Read the body first: only then does the server see the client
		// give up and cancel r.Context().
		b, _ := io.ReadAll(r.Body)
		if hang.Load() {
			<-r.Context().Done()
			return
		}
		var q struct {
			Variables struct {
				ID string `json:"id"`
			} `json:"variables"`
		}
		_ = json.Unmarshal(b, &q)
		_, _ = w.Write([]byte(`{"data":{"issue":{"id":"i","identifier":"` + q.Variables.ID + `","title":"t","description":"",` +
			`"state":{"name":"Done","type":"completed"},"team":{"key":"ENG"},"labels":{"nodes":[]},"children":{"nodes":[]},` +
			`"relations":{"nodes":[]},"inverseRelations":{"nodes":[]},"comments":{"nodes":[]}}}}`))
	}))
	t.Cleanup(gql.Close)

	c, clk, prs, ths := waitController(t)
	var logs lockedBuf
	c.log = slog.New(slog.NewTextHandler(&logs, nil))
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		Identities: map[string]config.Identity{
			"lin": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}, APIURL: gql.URL},
		},
	}
	installConfig(t, c, cfg)
	c.clients.linear = map[string]*linear.Client{"lin": linear.New(gql.URL, apicall.Static("lin_api_test"))}
	c.linearSvc().SetRequestTimeout(100 * time.Millisecond)

	ctx := t.Context()
	park := func(title string, cd domain.WaitCond) domain.Ticket {
		tk := devTask(t, c, title)
		_, err := c.waitAdd(ctx, waitAdmin(), rpc.WaitAddParams{ID: tk.ID, Reason: title, Conds: []domain.WaitCond{cd}})
		require.NoError(t, err)
		return tk
	}
	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "dep", Fields: json.RawMessage(`{"workflow":"w","state":"done"}`),
	})
	st := park("state", domain.WaitCond{Type: domain.WaitLinearState, Thread: "ENG-1", State: "done"})
	lb := park("label", domain.WaitCond{Type: domain.WaitLinearLabel, Thread: "ENG-2", Label: "blocked", Absent: true})
	rn := park("run", domain.WaitCond{Type: domain.WaitRun, Run: run.ID, State: "done"})

	wh := c.waitHost(prs, ths)
	warns := func() int { return strings.Count(logs.String(), `msg="linear unavailable"`) }

	pollWaits(t, c, wh)
	assert.Equal(t, []string{rn.ID}, readyIDs(t, c), "the run wait clears in the same pass")
	assert.Equal(t, int32(1), reqs.Load(), "the second Linear wait backs off instead of waiting out a timeout")
	assert.Equal(t, 1, warns())
	assert.NotContains(t, logs.String(), "waits: evaluate")

	pollWaits(t, c, wh)
	assert.Equal(t, int32(1), reqs.Load(), "still backing off")
	assert.Equal(t, 1, warns(), "one WARN per outage, not per pass")

	hang.Store(false)
	clk.advance(linearsvc.BackoffFirst)
	pollWaits(t, c, wh)
	assert.ElementsMatch(t, []string{rn.ID, st.ID, lb.ID}, readyIDs(t, c))
	assert.Equal(t, 1, warns())
	assert.Equal(t, 1, strings.Count(logs.String(), `msg="linear recovered"`))
}
