package runservice_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	recPR      = `{"number":5,"state":"open","merged":false,"head":{"sha":"aaaa1111bbbb","ref":"issue-5"}}`
	recReviews = `[[{"id":1,"user":{"login":"bob"},"state":"APPROVED","commit_id":"0000old","submitted_at":"2026-11-03T08:01:00Z"},
{"id":2,"user":{"login":"bob"},"state":"APPROVED","commit_id":"aaaa1111bbbb","submitted_at":"2026-11-03T08:05:00Z"}]]`
	recChecks = `[{"name":"build","bucket":"pass"},{"name":"lint","bucket":"pending"}]`
)

type fakePRs struct {
	mu      sync.Mutex
	pr      map[string]string
	reviews map[string]string
	checks  map[string]string
	issues  map[string]string
	runs    map[string]string
	calls   int
}

func (f *fakePRs) set(pr, reviews, checks string) {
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
	return github.ParseReviews([]byte(f.reviews[workflow.PRKey(repo, n)]))
}

func (f *fakePRs) Checks(_ context.Context, repo string, n int, _ string, _ bool) ([]github.Check, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return github.ParsePRChecks([]byte(f.checks[workflow.PRKey(repo, n)]))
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

type fakeReplies struct {
	mu sync.Mutex
	cs map[string][]github.Comment
}

func (f *fakeReplies) add(thread string, c github.Comment) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cs[thread] = append(f.cs[thread], c)
}

func (f *fakeReplies) Reply(_ context.Context, cd domain.WaitCond, since time.Time) (bool, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.cs[cd.Thread] {
		if c.At.Before(since) {
			continue
		}
		if cd.From == "" || strings.EqualFold(c.Author, cd.From) {
			return true, "reply from " + c.Author, nil
		}
	}
	return false, "no reply yet", nil
}

type waitHarness struct {
	t       *testing.T
	svc     *runservice.Service
	live    *runservice.Live
	pump    workflow.WaitPump
	st      store.Store
	clk     *clock.Fake
	prs     *fakePRs
	lin     *fakeLinearWait
	replies *fakeReplies
	claims  map[string]store.Claim
	held    []string
}

func newWaitHarness(t *testing.T) *waitHarness {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	h := &waitHarness{
		t:       t,
		st:      st,
		clk:     clk,
		prs:     &fakePRs{pr: map[string]string{}, reviews: map[string]string{}, checks: map[string]string{}, issues: map[string]string{}, runs: map[string]string{}},
		lin:     &fakeLinearWait{is: map[string]linear.Context{}},
		replies: &fakeReplies{cs: map[string][]github.Comment{}},
		claims:  map[string]store.Claim{},
	}
	h.svc = &runservice.Service{
		Store:     storeTickets{st},
		RunMu:     &sync.Mutex{},
		CommentMu: &sync.Mutex{},
		Log:       testutil.DiscardLog(),
		Clock:     clk,
		Wakes:     &h.pump.Wakes,
	}
	cfg := &config.Config{}
	h.live = &runservice.Live{
		Service:  h.svc,
		Config:   func() *config.Config { return cfg },
		HoldChat: func(_ context.Context, id string) { h.held = append(h.held, id) },
	}
	return h
}

func (h *waitHarness) admin() runservice.Caller {
	return runservice.Caller{
		Scope:   runservice.Scope{Admin: true, Actor: "admin", Project: "js"},
		Current: func(_ context.Context, id string) (string, error) { return id, nil },
		HeldClaim: func(ctx context.Context, id string) (store.Claim, error) {
			tk, err := h.st.Get(ctx, id)
			if err != nil {
				return store.Claim{}, err
			}
			return store.Claim{TicketID: tk.ID, Holder: tk.Holder, Fence: tk.Fence, LeaseUntil: tk.LeaseUntil}, nil
		},
	}
}

func (h *waitHarness) sessionCaller(sess domain.Ticket) runservice.Caller {
	return runservice.Caller{
		Scope: runservice.Scope{Actor: sess.ID, Session: sess.ID, Project: sess.Project},
		Current: func(_ context.Context, id string) (string, error) {
			if id != "" {
				return id, nil
			}
			if cl, ok := h.claims[sess.ID]; ok {
				return cl.TicketID, nil
			}
			return "", domain.ErrNotFound
		},
		HeldClaim: func(_ context.Context, id string) (store.Claim, error) {
			if cl, ok := h.claims[sess.ID]; ok && cl.TicketID == id {
				return cl, nil
			}
			return store.Claim{}, rpc.ErrForbidden
		},
	}
}

func (h *waitHarness) host() workflow.WaitHost {
	return h.live.WaitHost(h.prs, h.lin, h.replies)
}

func (h *waitHarness) poll() {
	h.t.Helper()
	h.pump.Reconcile(h.t.Context(), h.host(), workflow.Pending{All: true})
}

func (h *waitHarness) task(title string) domain.Ticket {
	h.t.Helper()
	return storetest.CreateTicket(h.t, h.st, store.NewTicket{Title: title, Pool: "dev"})
}

func (h *waitHarness) lastComment(id string) string {
	h.t.Helper()
	cs := storetest.Comments(h.t, h.st, id)
	require.NotEmpty(h.t, cs)
	return cs[len(cs)-1].Body
}

func (h *waitHarness) readyIDs() []string {
	h.t.Helper()
	ts, err := h.st.List(h.t.Context(), store.Filter{Project: "js", Ready: true})
	require.NoError(h.t, err)
	var ids []string
	for _, x := range ts {
		ids = append(ids, x.ID)
	}
	return ids
}

func TestWaitChecksCancelledPR(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	park := func() domain.Ticket {
		tk := h.task("ci")
		_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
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
	h.prs.set(recPR, `[[]]`, `[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pending"}]`)
	h.poll()
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)), "cancelled with another check pending: keep waiting")

	h.prs.set(recPR, `[[]]`, `[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pass"},{"name":"ui","bucket":"skipping"}]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)))
	assert.Contains(t, h.lastComment(a.ID), "invalidated: checks cancelled on aaaa111: go")

	b := park()
	h.prs.set(recPR, `[[]]`, `[{"name":"go","bucket":"fail"},{"name":"nix","bucket":"cancel"}]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, b.ID)))
	assert.Contains(t, h.lastComment(b.ID), "condition met: checks failed on aaaa111: go")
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
				h := newWaitHarness(t)
				cond := domain.WaitCond{Type: domain.WaitChecks, Repo: "acme/widget", State: tc.state, Workflow: tc.workflow}
				head := "aaaa1111"
				if form == "pr" {
					head = "aaaa1111bbbb"
					cond.PR = 5
					h.prs.set(recPR, `[[]]`, `[{"name":"go","bucket":"pass"}]`)
				} else {
					cond.SHA = head
				}
				h.prs.runs[head] = tc.runs
				tk := h.task("ci")
				_, err := h.svc.WaitAdd(t.Context(), h.admin(), rpc.WaitAddParams{ID: tk.ID, Reason: "CI", Conds: []domain.WaitCond{cond}})
				require.NoError(t, err)
				h.poll()
				w := domain.WaitOf(storetest.Get(t, h.st, tk.ID))
				if tc.met || tc.invalid {
					assert.Nil(t, w, "wait ended")
					body := h.lastComment(tk.ID)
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
	h := newWaitHarness(t)
	ctx := t.Context()
	park := func() domain.Ticket {
		tk := h.task("post-merge")
		_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
			ID: tk.ID, Reason: "master CI", Any: true,
			Conds: []domain.WaitCond{
				{Type: domain.WaitChecks, Repo: "acme/widget", SHA: "aaaa1111", State: "success"},
				{Type: domain.WaitChecks, Repo: "acme/widget", SHA: "aaaa1111", State: "failure"},
			},
		})
		require.NoError(t, err)
		return tk
	}
	set := func(cs string) { h.prs.checks["acme/widget#0"] = cs }

	a := park()
	set(`[{"name":"nix","bucket":"skipping"},{"name":"upload","bucket":"skipping"},{"name":"ci (workflow)","bucket":"pending"}]`)
	h.poll()
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)))
	set(`[{"name":"nix","bucket":"skipping"},{"name":"upload","bucket":"skipping"}]`)
	h.poll()
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)), "skipped checks alone are not green")

	set(`[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pending"},{"name":"release-please","bucket":"pass"}]`)
	h.poll()
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)), "a cancelled check is not a failure")

	set(`[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pass"},{"name":"ci (workflow)","bucket":"cancel"}]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)))
	assert.Contains(t, h.lastComment(a.ID), "invalidated: checks cancelled on aaaa111: go, ci (workflow)")

	b := park()
	set(`[{"name":"go","bucket":"fail"},{"name":"nix","bucket":"cancel"}]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, b.ID)))
	assert.Contains(t, h.lastComment(b.ID), "condition met: checks failed on aaaa111: go")

	d := park()
	set(`[{"name":"go","bucket":"pass"},{"name":"upload","bucket":"skipping"},{"name":"ci (workflow)","bucket":"pass"}]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, d.ID)))
	assert.Contains(t, h.lastComment(d.ID), "condition met: checks green on aaaa111")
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
				h := newWaitHarness(t)
				cond := domain.WaitCond{Type: domain.WaitChecks, Repo: "acme/widget", State: tc.state, Check: tc.check}
				if form == "pr" {
					cond.PR = 5
					h.prs.set(recPR, `[[]]`, tc.checks)
				} else {
					cond.SHA = "aaaa1111"
					h.prs.checks["acme/widget#0"] = tc.checks
				}
				tk := h.task("ci")
				_, err := h.svc.WaitAdd(t.Context(), h.admin(), rpc.WaitAddParams{ID: tk.ID, Reason: "CI", Conds: []domain.WaitCond{cond}})
				require.NoError(t, err)
				h.poll()
				w := domain.WaitOf(storetest.Get(t, h.st, tk.ID))
				if tc.met {
					assert.Nil(t, w, "wait ended")
					assert.Contains(t, h.lastComment(tk.ID), "condition met: "+tc.note)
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
	h := newWaitHarness(t)
	h.prs.set(recPR, `[[]]`, `[{"name":"go","bucket":"cancel"},{"name":"nix","bucket":"pending"}]`)
	tk := h.task("ci")
	_, err := h.svc.WaitAdd(t.Context(), h.admin(), rpc.WaitAddParams{
		ID: tk.ID, Reason: "CI",
		Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Check: "go", Required: true}},
	})
	require.NoError(t, err)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, tk.ID)))
	assert.Contains(t, h.lastComment(tk.ID), "invalidated: go cancelled on aaaa111: go")
}

func TestWaitApprovalAndChecks(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	sess := storetest.CreateSession(t, h.st, "dev")
	run := storetest.CreateRun(t, h.st, "w", domain.RunRunning, nil)
	step := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindStep, Title: "review", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"review","index":0,"retries":3,"failures":0}`),
	})
	_, h.claims[sess.ID] = storetest.Claim(t, h.st, step.ID, sess.ID)

	h.prs.set(recPR, `[[]]`, recChecks)
	_, err := h.svc.WaitAdd(ctx, h.sessionCaller(sess), rpc.WaitAddParams{
		Conds: []domain.WaitCond{
			{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob"},
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Required: true},
		},
		Reason: "needs bob's approval", Owner: "bob", Resume: true,
	})
	require.NoError(t, err)
	got := storetest.Get(t, h.st, step.ID)
	assert.Equal(t, domain.StatusOpen, got.Status)
	sf, err := domain.DecodeFields[domain.StepFields](got)
	require.NoError(t, err)
	assert.Equal(t, 0, sf.Failures, "parking is not a failed attempt")
	assert.Empty(t, h.readyIDs())
	_, _, err = h.st.ClaimNext(ctx, store.ClaimNext{Project: "js", Pool: "dev", Holder: sess.ID, Lease: time.Hour})
	require.ErrorIs(t, err, domain.ErrNoWork, "a waiting ticket cannot be claimed")

	h.poll()
	w := domain.WaitOf(storetest.Get(t, h.st, step.ID))
	require.NotNil(t, w)
	assert.Equal(t, "aaaa1111bbbb", w.Conds[0].Head, "head recorded on first evaluation")

	h.clk.Advance(time.Minute)
	h.prs.set(recPR, recReviews, recChecks)
	h.poll()
	w = domain.WaitOf(storetest.Get(t, h.st, step.ID))
	require.NotNil(t, w)
	assert.True(t, w.Conds[0].Met)
	assert.False(t, w.Conds[1].Met)

	h.prs.set(recPR, recReviews, `[{"name":"build","bucket":"pass"},{"name":"lint","bucket":"pass"}]`)
	h.poll()
	got = storetest.Get(t, h.st, step.ID)
	assert.Nil(t, domain.WaitOf(got))
	assert.Equal(t, sess.ID, got.Holder, "resume pre-assigns the parking session")
	assert.Equal(t, []string{step.ID}, h.readyIDs())
	assert.Contains(t, h.lastComment(step.ID), "wants APPROVED by bob on aaaa111, observed APPROVED")
}

func TestWaitHeadMoved(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	a := h.task("a")
	b := h.task("b")
	h.prs.set(recPR, `[[]]`, `[]`)
	_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "approval",
		Conds: []domain.WaitCond{{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob", Head: "aaaa1111bbbb"}},
	})
	require.NoError(t, err)
	_, err = h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
		ID: b.ID, Reason: "merge",
		Conds: []domain.WaitCond{{Type: domain.WaitPR, Repo: "acme/widget", PR: 5, State: "merged"}},
	})
	require.NoError(t, err)
	h.poll()
	assert.Equal(t, 1, h.prs.calls, "one PR fetch per pass")
	assert.Empty(t, h.readyIDs())

	h.prs.set(`{"state":"open","merged":false,"head":{"sha":"cccc2222"}}`, `[[]]`, `[]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)))
	assert.Contains(t, h.lastComment(a.ID), "invalidated: acme/widget#5 head moved aaaa111 -> cccc222")
	assert.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, b.ID)))

	h.prs.set(`{"state":"closed","merged":true,"head":{"sha":"cccc2222"}}`, `[[]]`, `[]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, b.ID)))
	assert.ElementsMatch(t, []string{a.ID, b.ID}, h.readyIDs())
}

func TestWaitChecksConflicting(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	a := h.task("a")
	h.prs.set(`{"state":"open","merged":false,"mergeable":null,"head":{"sha":"aaaa1111bbbb"}}`, `[[]]`, `[]`)
	_, err := h.svc.WaitAdd(t.Context(), h.admin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "ci",
		Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"}},
	})
	require.NoError(t, err)
	h.poll()
	assert.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)))

	h.prs.set(`{"state":"open","merged":false,"mergeable":false,"mergeable_state":"dirty","head":{"sha":"aaaa1111bbbb"}}`, `[[]]`, `[]`)
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, a.ID)))
	assert.Contains(t, h.lastComment(a.ID), "invalidated: acme/widget#5 conflicts with its base")
}

func TestWaitTimeoutAndReply(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	a := h.task("a")
	timeout := h.clk.Now().Add(time.Hour)
	_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "reply from alice", Owner: "alice", Timeout: &timeout,
		Conds: []domain.WaitCond{{Type: domain.WaitReply, Thread: "acme/widget#7", From: "alice"}},
	})
	require.NoError(t, err)
	b := h.task("b")
	_, err = h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
		ID: b.ID, Reason: "recheck tomorrow",
		Conds: []domain.WaitCond{{Type: domain.WaitTime, At: h.clk.Now().Add(2 * time.Hour)}},
	})
	require.NoError(t, err)

	h.poll()
	assert.Empty(t, h.held)

	h.clk.Advance(90 * time.Minute)
	h.replies.add("acme/widget#7", github.Comment{Author: "mallory", Body: "not alice", At: h.clk.Now()})
	h.poll()
	h.poll()
	got := storetest.Get(t, h.st, a.ID)
	assert.Contains(t, got.Labels, attention.NeedsHumanLabel)
	assert.True(t, domain.WaitOf(got).TimedOut)
	assert.Len(t, storetest.Comments(t, h.st, a.ID), 1, "timeout noted once")
	assert.Equal(t, []string{a.ID}, h.held)

	h.clk.Advance(time.Hour)
	h.replies.add("acme/widget#7", github.Comment{Author: "Alice", Body: "go ahead", At: h.clk.Now()})
	h.poll()
	got = storetest.Get(t, h.st, a.ID)
	assert.Nil(t, domain.WaitOf(got))
	assert.NotContains(t, got.Labels, attention.NeedsHumanLabel)
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, b.ID)), "time passed")

	list, err := h.svc.WaitList(ctx, h.admin().Scope, rpc.WaitListParams{})
	require.NoError(t, err)
	assert.Empty(t, list)
}

func TestWaitNextTime(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	at := h.clk.Now().Add(30 * time.Second)
	tk := h.task("t")
	_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{ID: tk.ID, Reason: "later", Conds: []domain.WaitCond{{Type: domain.WaitTime, At: at}}})
	require.NoError(t, err)
	h.svc.Wakes.Take()

	cleared := make(chan struct{})
	wh := h.host()
	wh.Apply = func(ctx context.Context, t domain.Ticket, w *domain.Wait, d workflow.Decision) error {
		err := h.live.ApplyWait(ctx, t, w, d)
		if err == nil && d.Clear {
			close(cleared)
			cancel()
		}
		return err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.pump.Run(ctx, wh)
	}()

	require.True(t, h.clk.WaitFor(1, t.Context().Done()))
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, tk.ID)))
	h.clk.Advance(30 * time.Second)
	<-cleared
	<-done
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, tk.ID)), "time condition clears before the poll interval")
}

func TestWaitStaleSnapshot(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tk := h.task("ci")
	h.prs.set(recPR, `[[]]`, `[{"name":"go","bucket":"pass"}]`)
	park := func(reason string) {
		_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
			ID: tk.ID, Reason: reason,
			Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"}},
		})
		require.NoError(t, err)
	}
	park("first")
	h.svc.Wakes.Take()

	wh := h.host()
	wh.Apply = func(ctx context.Context, snapshot domain.Ticket, w *domain.Wait, d workflow.Decision) error {
		if w.Reason == "first" {
			_, err := h.svc.WaitClear(ctx, h.admin().Scope, rpc.WaitClearParams{ID: tk.ID, Reason: "by hand"})
			require.NoError(t, err)
			park("second")
			require.ErrorIs(t, h.live.ApplyWait(ctx, snapshot, w, d), domain.ErrConflict)
			return nil
		}
		require.Equal(t, "second", w.Reason, "the newer wait is untouched")
		defer cancel()
		return h.live.ApplyWait(ctx, snapshot, w, d)
	}
	h.pump.Run(ctx, wh)
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, tk.ID)), "the wake during the pass triggers a fresh evaluation without a timer")
}

func TestWaitEventKinds(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	h.svc.Commit = "dddd0000"
	ctx := t.Context()
	h.lin.set("ENG-1", "In Progress", "started", "Blocked")

	run := storetest.CreateRun(t, h.st, "w", domain.RunRunning, nil)
	park := func(title string, cd domain.WaitCond) domain.Ticket {
		tk := h.task(title)
		_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{ID: tk.ID, Reason: title, Conds: []domain.WaitCond{cd}})
		require.NoError(t, err)
		return tk
	}
	tag := park("tag", domain.WaitCond{Type: domain.WaitTag, Repo: "acme/widget", Tag: "v1.2.3"})
	dep := park("deploy", domain.WaitCond{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "aaaa1111"})
	rn := park("run", domain.WaitCond{Type: domain.WaitRun, Run: run.ID, State: "done"})
	st := park("state", domain.WaitCond{Type: domain.WaitLinearState, Thread: "ENG-1", State: "done"})
	lb := park("label", domain.WaitCond{Type: domain.WaitLinearLabel, Thread: "ENG-1", Label: "blocked", Absent: true})

	h.prs.issues["compare:aaaa1111...dddd0000"] = "behind"
	h.poll()
	assert.Empty(t, h.readyIDs(), "nothing holds yet")
	assert.Equal(t, "deployed dddd000 does not contain aaaa111 yet", domain.WaitOf(storetest.Get(t, h.st, dep.ID)).Conds[0].Note)
	assert.Equal(t, "tag v1.2.3 not pushed to acme/widget yet", domain.WaitOf(storetest.Get(t, h.st, tag.ID)).Conds[0].Note)

	h.prs.issues["tag:acme/widget@v1.2.3"] = ""
	h.prs.issues["compare:aaaa1111...dddd0000"] = "ahead"
	h.poll()
	assert.ElementsMatch(t, []string{tag.ID, dep.ID}, h.readyIDs())
	assert.Contains(t, h.lastComment(dep.ID), "deployed dddd000 contains aaaa111")

	_, err := h.st.Update(ctx, "controller", run.ID, store.Update{Fields: json.RawMessage(`{"workflow":"w","state":"done"}`)})
	require.NoError(t, err)
	h.lin.set("ENG-1", "Done", "completed", "Blocked")
	h.poll()
	assert.ElementsMatch(t, []string{tag.ID, dep.ID, rn.ID, st.ID}, h.readyIDs(), "state matches the type, case-insensitive")
	assert.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, lb.ID)), "label still present")

	h.lin.set("ENG-1", "Done", "completed")
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, lb.ID)))
}

func TestWaitRunCancelled(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	run := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindRun, Title: "dep", Fields: json.RawMessage(`{"workflow":"w","state":"cancelled"}`),
	})
	a := h.task("a")
	b := h.task("b")
	for id, state := range map[string]string{a.ID: "done", b.ID: "closed"} {
		_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{ID: id, Reason: "dep", Conds: []domain.WaitCond{{Type: domain.WaitRun, Run: run.ID, State: state}}})
		require.NoError(t, err)
	}
	h.poll()
	assert.Contains(t, h.lastComment(a.ID), "invalidated: run "+run.ID+" was cancelled")
	assert.Contains(t, h.lastComment(b.ID), "condition met: run "+run.ID+" ended (cancelled)")
}

func TestWaitDeployNoCommit(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	a := h.task("a")
	_, err := h.svc.WaitAdd(t.Context(), h.admin(), rpc.WaitAddParams{
		ID: a.ID, Reason: "deploy",
		Conds: []domain.WaitCond{{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "aaaa1111"}},
	})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.ErrorContains(t, err, "reports no build commit")
}

func TestWaitLabel(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	tk := h.task("proposal")
	_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
		ID: tk.ID, Reason: "approval",
		Conds: []domain.WaitCond{{Type: domain.WaitLabel, Repo: "acme/app", Issue: 56, Label: "target"}},
	})
	require.NoError(t, err)

	h.prs.issues["acme/app#56"] = `{"number":56,"state":"open","labels":[{"name":"proposed"}]}`
	h.poll()
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, tk.ID)), "still proposed")

	h.prs.issues["acme/app#56"] = `{"number":56,"state":"open","labels":[{"name":"target"}]}`
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, tk.ID)), "labeled target")

	is, err := github.ParseIssue([]byte(`{"number":56,"state":"closed","state_reason":"not_planned","labels":[{"name":"proposed"}]}`))
	require.NoError(t, err)
	assert.Equal(t, "closed", is.State)
	require.Error(t, (&domain.Wait{Reason: "x", Conds: []domain.WaitCond{{Type: domain.WaitLabel, Repo: "acme/app"}}}).Validate(), "issue and label required")
}
