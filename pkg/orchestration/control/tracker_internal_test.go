package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func ghItem(repo, id, kind, actor, ref string, at time.Time) rpc.ActivityItem {
	return rpc.ActivityItem{
		ID: "gh:" + repo + ":" + id, Source: rpc.ActivityGitHub, Repo: repo, Kind: kind,
		Actor: actor, Bot: strings.HasSuffix(actor, "[bot]"), At: at, Title: kind, Ref: ref,
	}
}

func TestActivityRecord(t *testing.T) {
	t.Parallel()
	c, _, _ := activityController(t)
	sc := scope{actor: "js-s1", session: "js-s1", project: "js", pool: "dev"}
	_, err := c.activityRecord(t.Context(), sc, rpc.ActivityRecordParams{
		Action: "merge", Repo: "o/n", Target: "o/n#12", Decision: domain.GuardDeny, ExitCode: 1, Command: "gh pr merge 12",
	})
	require.NoError(t, err)
	res := listActivity(t, c, rpc.ActivityListParams{Kind: "gh-merge"})
	require.Len(t, res.Items, 1)
	it := res.Items[0]
	assert.Equal(t, "js-s1", it.Actor)
	assert.Equal(t, "12", it.Ref)
	assert.Equal(t, "o/n", it.Repo)
	assert.Contains(t, it.Title, "deny")
	assert.Equal(t, "gh pr merge 12", it.Body)

	_, err = c.activityRecord(t.Context(), sc, rpc.ActivityRecordParams{Action: "merge"})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

func TestActivityPollListAndLinks(t *testing.T) {
	t.Parallel()
	c, clk, src := activityController(t)
	now := clk.now()
	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "run",
		Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":255}}`),
	})
	mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "step", ParentID: run.ID,
		Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","pr":"260"}}`),
	})
	src.gh["gfx-labs/jobshop"] = []rpc.ActivityItem{
		ghItem("gfx-labs/jobshop", "1", "comment", "elee1766", "255", now.Add(-time.Hour)),
		ghItem("gfx-labs/jobshop", "2", "review", "elee-agent[bot]", "260", now.Add(-2*time.Hour)),
		ghItem("gfx-labs/jobshop", "old", "push", "elee1766", "", now.Add(-48*time.Hour)),
	}
	src.gh["gfx-labs/acphost"] = []rpc.ActivityItem{ghItem("gfx-labs/acphost", "3", "ci", "elee1766", "", now.Add(-30*time.Minute))}

	assert.Equal(t, 3, c.activitySvc().Poll(t.Context(), src))
	assert.Equal(t, 0, c.activitySvc().Poll(t.Context(), src), "items are deduped by id")

	res := listActivity(t, c, rpc.ActivityListParams{})
	require.Len(t, res.Items, 3, "the 48h-old push is outside the 24h window")
	assert.Equal(t, []string{"github:gfx-labs/acphost", "github:gfx-labs/jobshop"}, res.Sources)
	assert.Equal(t, "ci", res.Items[0].Kind, "newest first")
	assert.Equal(t, []string{run.ID}, res.Items[1].Tickets, "issue links to its run")
	assert.Equal(t, []string{run.ID}, res.Items[2].Tickets, "a step's PR links to the step's run")
	assert.Len(t, listActivity(t, c, rpc.ActivityListParams{Ticket: run.ID}).Items, 2)

	_, err := c.activityList(t.Context(), scope{admin: true, actor: "admin"}, rpc.ActivityListParams{Bots: "robots"})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

type fakePulls struct {
	*fakeActivity
	prs     map[int]github.Pull
	commits map[string][]int
	pulls   []github.PullSummary
	err     error
	calls   int
}

func (f *fakePulls) ListPulls(context.Context, string) ([]github.PullSummary, error) {
	f.calls++
	return f.pulls, f.err
}

func (f *fakePulls) PullRequest(_ context.Context, _ string, n int) (github.Pull, error) {
	if f.err != nil {
		return github.Pull{}, f.err
	}
	pr, ok := f.prs[n]
	if !ok {
		return github.Pull{}, fmt.Errorf("no PR %d", n)
	}
	return pr, nil
}

func (f *fakePulls) CommitPulls(_ context.Context, _, sha string) ([]int, error) {
	return f.commits[sha], nil
}

var (
	_ activity.Source   = (*fakePulls)(nil)
	_ github.PullSource = (*fakePulls)(nil)
	_ github.PullLister = (*fakePulls)(nil)
)

func TestRevertLearning(t *testing.T) {
	t.Parallel()
	const revRepo = "gfx-labs/jobshop"
	c, clk, fa := activityController(t)
	now := clk.now()
	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"done"}`),
		Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":265}}`),
	})
	step := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "implement", ParentID: run.ID,
		Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
	})
	_, err := store.AddComment(t.Context(), c.store, "s1", step.ID, "PR https://github.com/gfx-labs/jobshop/pull/268 head abc")
	require.NoError(t, err)

	src := &fakePulls{
		fakeActivity: fa,
		prs: map[int]github.Pull{
			268: {Number: 268, Title: "recall (#265)", Merged: true, MergeCommitSHA: "aaaa1111bbbb"},
			270: {Number: 270, Title: "other fix", Body: "plain change", Merged: true, MergeCommitSHA: "cccc"},
			271: {Number: 271, Title: `Revert "recall (#265)"`, Body: "This reverts commit aaaa1111bbbb.\n\nbroke deploy", Merged: true, HTMLURL: "https://github.com/gfx-labs/jobshop/pull/271"},
			280: {Number: 280, Title: "manual", Merged: true, MergeCommitSHA: "dddd"},
			281: {Number: 281, Title: `Revert "manual"`, Body: "Reverts gfx-labs/jobshop#280", Merged: true},
		},
		commits: map[string][]int{"aaaa1111bbbb": {268}},
	}
	c.activitySrc = src
	mergeItem := func(id string, n int, at time.Time) rpc.ActivityItem {
		return ghItem(revRepo, id, "merge", "elee1766", fmt.Sprint(n), at)
	}
	revertLearnings := func() []domain.Learning {
		t.Helper()
		ls, err := knowledge.ListLearnings(t.Context(), c.store, store.LearningFilter{Kind: domain.LearningCorrection})
		require.NoError(t, err)
		return ls
	}

	fa.gh[revRepo] = []rpc.ActivityItem{
		mergeItem("m270", 270, now.Add(-3*time.Minute)),
		mergeItem("m281", 281, now.Add(-2*time.Minute)),
	}
	c.activitySvc().Poll(t.Context(), src)
	assert.Empty(t, revertLearnings(), "a non-revert and a revert of a non-jobshop PR record nothing")

	fa.gh[revRepo] = append(fa.gh[revRepo], mergeItem("m271", 271, now.Add(-time.Minute)))
	c.activitySvc().Poll(t.Context(), src)
	ls := revertLearnings()
	require.Len(t, ls, 1)
	l := ls[0]
	assert.Equal(t, run.ID, l.Ticket)
	assert.Equal(t, domain.LearningSourceController, l.Source)
	assert.Equal(t, "repo:"+revRepo, l.Scope)
	assert.Contains(t, l.Summary, "PR #268 for issue #265")
	assert.Contains(t, l.Summary, "reverted by PR #271")
	assert.Contains(t, l.Fix, "broke deploy")

	// Seen again (cache lost, the event re-listed): still one learning.
	require.NoError(t, os.Remove(filepath.Join(c.root.Dir, activity.File)))
	c.services.activity = lazy[activity.Service]{}
	c.activitySvc().Load()
	c.activitySvc().Poll(t.Context(), src)
	assert.Len(t, revertLearnings(), 1, "a revert is recorded once")
}

func controllerComments(t *testing.T, st store.Store, id string) []string {
	t.Helper()
	var out []string
	for _, cm := range storetest.Comments(t, st, id) {
		if cm.Author == "controller" {
			out = append(out, cm.Body)
		}
	}
	return out
}

func TestRebaseResolution(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		noSource bool
		prs      map[int]github.Pull
		wantRes  string
		wantWhy  bool
	}{
		{"dirty", false, map[int]github.Pull{300: {Number: 300, MergeableState: "dirty"}}, domain.ResolutionRebase, false},
		{"behind", false, map[int]github.Pull{300: {Number: 300, MergeableState: "behind"}}, domain.ResolutionRebase, false},
		{"clean", false, map[int]github.Pull{300: {Number: 300, MergeableState: "clean"}}, "failed", true},
		{"read error", false, nil, domain.ResolutionRebase, false},
		{"unknown", false, map[int]github.Pull{300: {Number: 300, MergeableState: "unknown"}}, domain.ResolutionRebase, false},
		{"nil source", true, nil, domain.ResolutionRebase, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, _, fa := activityController(t)
			if tc.noSource {
				c.activitySrc = fa
			} else {
				c.activitySrc = &fakePulls{fakeActivity: fa, prs: tc.prs}
			}
			run := storetest.CreateRun(t, c.store, "pr-work", domain.RunRunning, nil)
			impl := storetest.CreateStep(t, c.store, run.ID, "implement", "dev", 0)
			review := storetest.CreateStep(t, c.store, run.ID, "review-merge", "dev", 1)
			storetest.AddComment(t, c.store, "s1", impl.ID, "PR https://github.com/gfx-labs/jobshop/pull/300 head abc")

			res, why := c.rebaseResolution(t.Context(), review)
			assert.Equal(t, tc.wantRes, res)
			assert.Equal(t, tc.wantWhy, strings.HasPrefix(why, "close -r rebase counted as failed"))
		})
	}
}

func TestExistingPRs(t *testing.T) {
	t.Parallel()
	const ghMeta = `{"github":{"repo":"gfx-labs/jobshop","issue":1251}}`
	other := github.PullSummary{Number: 1252, Title: "fix: the thing (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1252", Head: "issue-1251", Open: true}

	for _, tc := range []struct {
		name     string
		pulls    []github.PullSummary
		meta     string
		workflow string
		first    string
		contains []string
	}{
		{
			name: "open PR from another session", pulls: []github.PullSummary{other}, meta: ghMeta, workflow: "pr-work",
			first:    "Open PR from another session already names #1251",
			contains: []string{"- open #1252: fix: the thing (#1251) https://github.com/gfx-labs/jobshop/pull/1252"},
		},
		{
			name: "none", pulls: []github.PullSummary{{Number: 9, Title: "unrelated (#12)", Open: true}}, meta: ghMeta, workflow: "pr-work",
			first: "Existing PR check: no open or merged PR in gfx-labs/jobshop names #1251.",
		},
		{
			name: "merged only", meta: ghMeta, workflow: "pr-work",
			pulls: []github.PullSummary{{Number: 1250, Title: "x", Body: "Fixes #1251.", Merged: true}},
			first: "Existing PRs name #1251 (none open from another session).", contains: []string{"- merged #1250: x"},
		},
		{
			name: "closed unmerged skipped", meta: ghMeta, workflow: "pr-work",
			pulls: []github.PullSummary{{Number: 1249, Title: "x (#1251)"}},
			first: "Existing PR check: no open or merged PR",
		},
		{
			name: "linear key in branch", workflow: "pr-work-linear",
			meta:  `{"github":{"repo":"gfx-labs/jobshop"},"linear":{"workspace":"gfx-labs","issue":"JOB-219"}}`,
			pulls: []github.PullSummary{{Number: 1300, Title: "other", Head: "issue-JOB-219", Open: true}, {Number: 1301, Title: "fix (JOB-2190)", Open: true}},
			first: "Open PR from another session already names JOB-219", contains: []string{"#1300"},
		},
		{
			name: "prefixed workflow", pulls: []github.PullSummary{other}, meta: ghMeta, workflow: "gfx-pr-work",
			first: "Open PR from another session already names #1251",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, _, fa := activityController(t)
			c.activitySrc = &fakePulls{fakeActivity: fa, pulls: tc.pulls}
			run := mkTicket(t, c, store.NewTicket{
				Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"` + tc.workflow + `","state":"running"}`),
				Meta: json.RawMessage(tc.meta),
			})
			step := storetest.CreateStep(t, c.store, run.ID, "implement", "dev", 0)

			c.noteExistingPRs(t.Context(), step, true)
			got := controllerComments(t, c.store, step.ID)
			require.Len(t, got, 1)
			assert.True(t, strings.HasPrefix(got[0], tc.first), got[0])
			for _, s := range tc.contains {
				assert.Contains(t, got[0], s)
			}
		})
	}

	t.Run("non-implement, non-pr-work, own PR and read error ignored", func(t *testing.T) {
		t.Parallel()
		c, _, fa := activityController(t)
		src := &fakePulls{fakeActivity: fa}
		c.activitySrc = src
		run := mkTicket(t, c, store.NewTicket{
			Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`), Meta: json.RawMessage(ghMeta),
		})
		route := storetest.CreateStep(t, c.store, run.ID, "route", "dev", 0)
		c.noteExistingPRs(t.Context(), route, true)
		assert.Empty(t, controllerComments(t, c.store, route.ID))
		assert.Zero(t, src.calls)

		otherRun := mkTicket(t, c, store.NewTicket{
			Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"ci-repair","state":"running"}`), Meta: json.RawMessage(ghMeta),
		})
		otherImpl := storetest.CreateStep(t, c.store, otherRun.ID, "implement", "dev", 0)
		c.noteExistingPRs(t.Context(), otherImpl, true)
		assert.Empty(t, controllerComments(t, c.store, otherImpl.ID))
		assert.Zero(t, src.calls)

		impl := storetest.CreateStep(t, c.store, run.ID, "implement", "dev", 1)
		storetest.AddComment(t, c.store, "s1", impl.ID, "PR https://github.com/gfx-labs/jobshop/pull/1260")
		src.pulls = []github.PullSummary{{Number: 1260, Title: "mine (#1251)", Open: true}}
		c.noteExistingPRs(t.Context(), impl, false)
		assert.Equal(t, 1, src.calls)
		assert.Empty(t, controllerComments(t, c.store, impl.ID), "own PR only produces no notice at PR record time")

		src.err = errors.New("rate limited")
		c.noteExistingPRs(t.Context(), impl, true)
		assert.Equal(t, 2, src.calls)
		assert.Empty(t, controllerComments(t, c.store, impl.ID), "GitHub error is logged and skipped")
	})
}

func TestExistingPRsAtPRRecord(t *testing.T) {
	t.Parallel()
	c, _, fa := activityController(t)
	ctx := t.Context()
	mine := github.PullSummary{Number: 1260, Title: "mine (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1260", Open: true}
	src := &fakePulls{fakeActivity: fa, pulls: []github.PullSummary{mine}}
	c.activitySrc = src

	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "run",
		Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":1251}}`),
	})
	step := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "implement", ParentID: run.ID, Pool: "dev",
		Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
	})

	c.noteExistingPRs(ctx, step, true)
	got := controllerComments(t, c.store, step.ID)
	require.Len(t, got, 1, "the claim found a PR already: it is another session's")
	assert.True(t, strings.HasPrefix(got[0], "Open PR from another session"))

	// The step records its own PR; the only PR that names the issue is now its own.
	const prBody = "PR https://github.com/gfx-labs/jobshop/pull/1260"
	storetest.AddComment(t, c.store, "s1", step.ID, prBody)
	c.notePRRecorded(ctx, step, prBody)
	assert.Len(t, controllerComments(t, c.store, step.ID), 1, "own PR only: nothing new at the PR record")

	// Another session's PR appears before the push is recorded.
	rival := github.PullSummary{Number: 1261, Title: "rival (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1261", Head: "issue-1251-b", Open: true}
	src.pulls = []github.PullSummary{mine, rival}
	calls := src.calls
	storetest.AddComment(t, c.store, "s1", step.ID, "no PR link here")
	c.notePRRecorded(ctx, step, "no PR link here")
	assert.Equal(t, calls, src.calls, "a comment without a PR link does not read GitHub")
	assert.Len(t, controllerComments(t, c.store, step.ID), 1)

	const headBody = "PR https://github.com/gfx-labs/jobshop/pull/1260 head abc"
	storetest.AddComment(t, c.store, "s1", step.ID, headBody)
	c.notePRRecorded(ctx, step, headBody)
	assert.Equal(t, calls+1, src.calls)
	got = controllerComments(t, c.store, step.ID)
	require.Len(t, got, 2)
	assert.True(t, strings.HasPrefix(got[1], "Open PR from another session already names #1251"), got[1])
	assert.Contains(t, got[1], "- open #1260 (this run)")
	assert.Contains(t, got[1], "- open #1261:")

	// A follow-up check with an unchanged answer adds nothing (commentOnce dedup).
	c.noteExistingPRs(ctx, step, false)
	assert.Len(t, controllerComments(t, c.store, step.ID), 2)
}

type ghCall struct {
	Method, Path string
	Body         map[string]any
}

// decisionGitHub serves testdata/github_decision.json (responses recorded
// from acphost#56) and records each call.
func decisionGitHub(t *testing.T) (*httptest.Server, func() []ghCall) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "github_decision.json"))
	require.NoError(t, err)
	var rec map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &rec))
	var mu sync.Mutex
	var calls []ghCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer ghp_x", r.Header.Get("Authorization"))
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		mu.Lock()
		calls = append(calls, ghCall{r.Method, r.URL.Path, body})
		mu.Unlock()
		key := ""
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/issues/56/labels":
			key = "labels_add"
		case r.Method == http.MethodDelete && r.URL.Path == "/repos/acme/app/issues/56/labels/proposed":
			key = "labels_remove"
		case r.Method == http.MethodPost && r.URL.Path == "/repos/acme/app/issues/56/comments":
			w.WriteHeader(http.StatusCreated)
			key = "comment"
		case r.Method == http.MethodPatch && r.URL.Path == "/repos/acme/app/issues/56":
			key = "issue_closed"
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Not Found"}`))
			return
		}
		_, _ = w.Write(rec[key])
	}))
	t.Cleanup(srv.Close)
	return srv, func() []ghCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]ghCall(nil), calls...)
	}
}

func decisionController(t *testing.T) (*Controller, func() []ghCall) {
	t.Helper()
	srv, calls := decisionGitHub(t)
	dir := t.TempDir()
	pat := filepath.Join(dir, "pat")
	testutil.WriteText(t, pat, "ghp_x\n")
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Identities: map[string]config.Identity{
			"me": {Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"acme/*"}, APIURL: srv.URL},
		},
	}
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	c.minter = identity.NewMinter()
	return c, calls
}

func TestDecisionGitHubApprove(t *testing.T) {
	t.Parallel()
	c, calls := decisionController(t)
	tk := domain.Ticket{
		ID: "js-1", Status: domain.StatusOpen, Labels: []string{attention.ProposedLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/app","issue":56}}`),
	}
	dec, err := attention.PlanDecision(tk, rpc.DecisionResolveParams{ID: tk.ID, Action: rpc.DecisionApprove, Note: "go"}, "desk:alice", github.RefNumber)
	require.NoError(t, err)
	for _, ch := range dec.GitHubChanges() {
		require.NoError(t, c.githubWrite(t.Context(), dec.Ref.Repo, ch))
	}
	got := calls()
	require.Len(t, got, 3)
	assert.Equal(t, ghCall{"POST", "/repos/acme/app/issues/56/labels", map[string]any{"labels": []any{"target"}}}, got[0])
	assert.Equal(t, ghCall{"DELETE", "/repos/acme/app/issues/56/labels/proposed", nil}, got[1])
	assert.Equal(t, "POST", got[2].Method)
	assert.Equal(t, "Approved as target by desk:alice.\n\ngo", got[2].Body["body"])
}

func TestDecisionGitHubReject(t *testing.T) {
	t.Parallel()
	c, calls := decisionController(t)
	tk := domain.Ticket{
		ID: "js-1", Status: domain.StatusOpen, Labels: []string{attention.ProposedLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/app","issue":56}}`),
	}
	dec, err := attention.PlanDecision(tk, rpc.DecisionResolveParams{ID: tk.ID, Action: rpc.DecisionReject}, "desk:alice", github.RefNumber)
	require.NoError(t, err)
	for _, ch := range dec.GitHubChanges() {
		require.NoError(t, c.githubWrite(t.Context(), dec.Ref.Repo, ch))
	}
	got := calls()
	require.Len(t, got, 2)
	assert.Equal(t, "/repos/acme/app/issues/56/comments", got[0].Path)
	assert.Equal(t, ghCall{"PATCH", "/repos/acme/app/issues/56", map[string]any{"state": "closed", "state_reason": "not_planned"}}, got[1])
}

type propLinear struct {
	mu       sync.Mutex
	state    map[string]string
	labels   map[string][]string
	comments map[string][]string
}

var propStates = []map[string]any{
	{"id": "s-backlog", "name": "Backlog", "type": "backlog"},
	{"id": "s-todo", "name": "Todo", "type": "unstarted"},
	{"id": "s-done", "name": "Done", "type": "completed"},
	{"id": "s-canceled", "name": "Canceled", "type": "canceled"},
}

func stateType(name string) string {
	for _, s := range propStates {
		if s["name"] == name {
			return s["type"].(string)
		}
	}
	return ""
}

func (f *propLinear) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		f.mu.Lock()
		defer f.mu.Unlock()
		out := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
		id, _ := q.Variables["id"].(string)
		ref := func(k string) map[string]any {
			return map[string]any{"identifier": k, "title": k, "state": map[string]any{"name": f.state[k], "type": stateType(f.state[k])}}
		}
		switch {
		case strings.Contains(q.Query, "commentCreate"):
			in, _ := q.Variables["input"].(map[string]any)
			iid, _ := in["issueId"].(string)
			body, _ := in["body"].(string)
			f.comments[iid] = append(f.comments[iid], body)
			out(map[string]any{"commentCreate": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueUpdate"):
			in, _ := q.Variables["input"].(map[string]any)
			for _, s := range propStates {
				if s["id"] == in["stateId"] {
					f.state[id] = s["name"].(string)
				}
			}
			out(map[string]any{"issueUpdate": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueAddLabel"):
			l := strings.TrimPrefix(q.Variables["labelId"].(string), "lab-")
			if !slices.Contains(f.labels[id], l) {
				f.labels[id] = append(f.labels[id], l)
			}
			out(map[string]any{"issueAddLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueRemoveLabel"):
			l := strings.TrimPrefix(q.Variables["labelId"].(string), "lab-")
			f.labels[id] = slices.DeleteFunc(f.labels[id], func(s string) bool { return s == l })
			out(map[string]any{"issueRemoveLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueLabels("):
			out(map[string]any{"issueLabels": map[string]any{"nodes": []any{map[string]any{"id": "lab-" + q.Variables["name"].(string), "team": nil}}}})
		case strings.Contains(q.Query, "states(first"):
			out(map[string]any{"team": map[string]any{"states": map[string]any{"nodes": propStates, "pageInfo": map[string]any{"hasNextPage": false}}}})
		case strings.Contains(q.Query, "labels { nodes { id name } }"):
			var ns []any
			for _, l := range f.labels[id] {
				ns = append(ns, map[string]any{"id": "lab-" + l, "name": l})
			}
			out(map[string]any{"issue": map[string]any{"id": id, "labels": map[string]any{"nodes": ns}}})
		case strings.Contains(q.Query, "children("):
			var ch []any
			if id == "JOB-1" {
				ch = []any{ref("JOB-2"), ref("JOB-3"), ref("JOB-4")}
			}
			out(map[string]any{"issue": map[string]any{
				"id": id, "identifier": id, "title": id, "state": map[string]any{"name": f.state[id]}, "team": map[string]any{"id": "t", "key": "JOB"},
				"labels": map[string]any{"nodes": []any{}}, "children": map[string]any{"nodes": ch},
				"relations": map[string]any{"nodes": []any{}}, "inverseRelations": map[string]any{"nodes": []any{}}, "comments": map[string]any{"nodes": []any{}},
			}})
		default:
			out(map[string]any{"issue": map[string]any{"id": id, "identifier": id, "title": id, "state": map[string]any{"name": f.state[id]}, "team": map[string]any{"id": "t", "key": "JOB"}, "comments": map[string]any{"nodes": []any{}}}})
		}
	}
}

func propController(t *testing.T) (*Controller, *propLinear) {
	t.Helper()
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "tok")
	testutil.WriteText(t, tokFile, "lin_api_x\n")
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Identities: map[string]config.Identity{
			"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"JOB"}},
		},
	}
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	f := &propLinear{
		state:    map[string]string{"JOB-1": "Backlog", "JOB-2": "Backlog", "JOB-3": "Done", "JOB-4": "Backlog"},
		labels:   map[string][]string{"JOB-1": {attention.ProposedLabel}},
		comments: map[string][]string{},
	}
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	c.minter, c.linearURL = identity.NewMinter(), srv.URL
	return c, f
}

// TestApproveLinear (JOB-17): approving a Linear proposal relabels it
// proposed -> target and moves its open sub-issues to Todo.
func TestApproveLinear(t *testing.T) {
	t.Parallel()
	c, f := propController(t)
	require.NoError(t, c.approveLinear(t.Context(), "JOB-1", "Approved as target by desk:alice."))
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, []string{attention.TargetLabel}, f.labels["JOB-1"])
	assert.Equal(t, map[string]string{"JOB-1": "Backlog", "JOB-2": "Todo", "JOB-3": "Done", "JOB-4": "Todo"}, f.state)
	assert.Equal(t, []string{"Approved as target by desk:alice."}, f.comments["JOB-1"])
}

// TestRejectLinear: rejecting cancels the proposal issue.
func TestRejectLinear(t *testing.T) {
	t.Parallel()
	c, f := propController(t)
	require.NoError(t, c.rejectLinear(t.Context(), "JOB-1", "Rejected by bob."))
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, "Canceled", f.state["JOB-1"])
	assert.Equal(t, "Backlog", f.state["JOB-2"])
	assert.Equal(t, []string{"Rejected by bob."}, f.comments["JOB-1"])
}

const identityYAML = `
projects:
  js: {identities: [elee]}
  other: {}
agents:
  a: {command: x}
pools:
  dev: {project: js, agent: a, dir: /tmp}
  linear: {project: js, agent: a, dir: /tmp, identities: [lin]}
identities:
  elee:
    kind: github-app
    app_id: 1
    private_key_file: %[1]s
    installations: {gfx-labs: 11}
    repos: ["gfx-labs/*"]
    api_url: %[3]s
  second:
    kind: github-app
    app_id: 2
    private_key_file: %[1]s
    installations: {acme: 22}
    repos: [acme/site]
    api_url: %[3]s
  lin:
    kind: linear
    token_file: %[2]s
    workspace: acme
    teams: [ENG]
`

// TestIdentityToken: sessions get tokens only through their project and
// pool identities, each repo resolves its own identity, and an uncovered
// target is refused as forbidden (#200).
func TestIdentityToken(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	keyPath := writeRSAKey(t)
	linPath := filepath.Join(dir, "linear")
	testutil.WriteText(t, linPath, "lin_api_1\n")
	exp := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	var mints atomic.Int32
	ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mints.Add(1)
		inst := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/app/installations/"), "/access_tokens")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"token": "ghs-" + inst, "expires_at": exp.Format(time.RFC3339)})
	}))
	t.Cleanup(ghSrv.Close)

	cfg, err := config.Parse(fmt.Appendf(nil, identityYAML, keyPath, linPath, ghSrv.URL))
	require.NoError(t, err)
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	c.minter = identity.NewMinter()
	ctx := t.Context()

	dev := scope{actor: "s1", project: "js", pool: "dev"}
	r, err := c.identityToken(ctx, dev, rpc.IdentityParams{Target: "gfx-labs/jobshop"})
	require.NoError(t, err)
	assert.Equal(t, rpc.IdentityTokenResult{Identity: "elee", Kind: config.IdentityGitHubApp, Token: "ghs-11", Expires: exp}, r)

	for _, tc := range []struct {
		sc     scope
		target string
	}{
		{dev, "acme/site"},
		{dev, "ENG"},
		{scope{actor: "s2", project: "other"}, "gfx-labs/jobshop"},
		{dev, "someone/else"},
	} {
		_, err := c.identityToken(ctx, tc.sc, rpc.IdentityParams{Target: tc.target})
		require.Error(t, err, tc.target)
		assert.ErrorIs(t, err, rpc.ErrForbidden, tc.target)
		assert.Contains(t, err.Error(), "no identity covers "+tc.target)
	}

	lin := scope{actor: "s3", project: "js", pool: "linear"}
	r, err = c.identityToken(ctx, lin, rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, "lin_api_1", r.(rpc.IdentityTokenResult).Token)

	admin := scope{admin: true, actor: "admin"}
	r, err = c.identityCheck(ctx, admin, rpc.IdentityParams{Target: "acme/site"})
	require.NoError(t, err)
	assert.Equal(t, "second", r.(rpc.IdentityCheckResult).Identity)

	v, err := c.identityList(ctx, admin, struct{}{})
	require.NoError(t, err)
	infos := v.([]rpc.IdentityInfo)
	require.Len(t, infos, 3)
	assert.Equal(t, []string{"js"}, infos[0].Projects)
	assert.Equal(t, []string{"linear"}, infos[1].Pools)
	assert.Equal(t, int32(2), mints.Load())
}

// TestLinearAppCheck: identity check reads viewer with Bearer auth,
// fails on credential errors, and never logs the token (#278).
func TestLinearAppCheck(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name, s string) string {
		p := filepath.Join(dir, name)
		testutil.WriteText(t, p, s+"\n")
		return p
	}
	var failCreds atomic.Bool
	tokSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if failCreds.Load() {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `{"error":"invalid_client"}`)
			return
		}
		_, _ = io.WriteString(w, `{"access_token":"oauth-tok-1","expires_in":3600}`)
	}))
	t.Cleanup(tokSrv.Close)
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer oauth-tok-1" {
			_, _ = w.Write([]byte(`{"errors":[{"message":"Authentication required"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"viewer":{"id":"u1","name":"elee-agent"}}}`))
	}))
	t.Cleanup(gql.Close)
	yaml := fmt.Sprintf(`
projects: {js: {}}
identities:
  lapp:
    kind: linear-app
    client_id_file: %s
    client_secret_file: %s
    token_url: %s
    workspace: acme
    teams: [ENG]
`, write("cid", "cid"), write("secret", "good"), tokSrv.URL)
	cfg, err := config.Parse([]byte(yaml))
	require.NoError(t, err)
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	var logs strings.Builder
	c.log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	c.minter, c.linearURL = identity.NewMinter(), gql.URL
	admin := scope{admin: true, actor: "admin"}

	r, err := c.identityCheck(t.Context(), admin, rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	res := r.(rpc.IdentityCheckResult)
	assert.Equal(t, "elee-agent", res.Viewer)
	assert.Equal(t, config.IdentityLinearApp, res.Kind)
	_, err = c.identityToken(t.Context(), admin, rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	assert.NotContains(t, logs.String(), "oauth-tok-1", "the token is never logged")

	failCreds.Store(true)
	c.minter.Forget()
	_, err = c.identityCheck(t.Context(), admin, rpc.IdentityParams{Target: "ENG"})
	require.ErrorContains(t, err, "invalid_client")
}

// TestIdentityTokenStaleRoutesToRenew: passing Stale calls Renew only for
// Linear identities; GitHub identities ignore Stale.
func TestIdentityTokenStaleRoutesToRenew(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key := filepath.Join(dir, "key")
	testutil.WriteText(t, key, "gh-tok\n")
	var seq atomic.Int32
	tokSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := seq.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"access_token":"lapp-tok-%d","expires_in":3600}`, n)
	}))
	t.Cleanup(tokSrv.Close)
	cfg, err := config.Parse([]byte("projects: {js: {identities: [lapp, gh]}}\nidentities:\n  lapp:\n    kind: linear-app\n    client_id_file: " +
		key + "\n    client_secret_file: " + key + "\n    token_url: " + tokSrv.URL + "\n    workspace: acme\n    teams: [ENG]\n  gh:\n    kind: github-token\n    token_file: " + key + "\n    repos: [acme/app]\n"))
	require.NoError(t, err)
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	c.minter = identity.NewMinter()
	sc := scope{actor: "js-s-1", project: "js"}

	r, err := c.identityToken(t.Context(), sc, rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, "lapp-tok-1", r.(rpc.IdentityTokenResult).Token)

	r, err = c.identityToken(t.Context(), sc, rpc.IdentityParams{Target: "ENG", Stale: "lapp-tok-1"})
	require.NoError(t, err)
	assert.Equal(t, "lapp-tok-2", r.(rpc.IdentityTokenResult).Token)

	r, err = c.identityToken(t.Context(), sc, rpc.IdentityParams{Target: "acme/app", Stale: "old-gh"})
	require.NoError(t, err)
	assert.Equal(t, "gh-tok", r.(rpc.IdentityTokenResult).Token)
	assert.Equal(t, int32(2), seq.Load())
}

const eventTriggerYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
triggers:
  green:
    on:
      - github: {event: workflow_run, action: completed, workflow: ci, branch: master, conclusion: success}
    command:
      run: echo deploy {{.event.head_sha}} >> deployed
  red:
    on:
      - github: {event: workflow_run, action: completed, workflow: ci, conclusion: failure}
    fallback: 10m
    when:
      check: "test -s red && cat red"
    ticket: {title: "master red", pool: dev}
  broken:
    on:
      - github: {event: push, branch: broken}
    command:
      run: echo nope; exit 3
`

func workflowRunItem(delivery, branch, conclusion, sha string) domain.InboxItem {
	p, _ := json.Marshal(map[string]any{
		"action": "completed",
		"workflow_run": map[string]any{
			"name": "CI", "path": ".github/workflows/ci.yml", "head_branch": branch,
			"head_sha": sha, "conclusion": conclusion,
		},
		"repository": map[string]any{"full_name": "acme/app"},
	})
	return domain.InboxItem{Source: "github", DeliveryID: delivery, Kind: "workflow_run", RepoOrTeam: "acme/app", Payload: p}
}

func fireTriggerEvents(ctx context.Context, c *Controller, items ...domain.InboxItem) {
	cfg := c.config()
	for _, it := range items {
		ev := triggers.EventOf(it)
		for name, tr := range cfg.Triggers {
			if len(tr.On) > 0 && triggers.On(tr, ev) {
				c.triggerEngine().OnEvent(ctx, cfg, name, tr, ev)
			}
		}
	}
}

func triggerTickets(t *testing.T, st store.Store, name string) []domain.Ticket {
	t.Helper()
	ts, err := st.List(t.Context(), store.Filter{MetaPack: triggers.Pack, MetaKey: "name", MetaValue: name})
	require.NoError(t, err)
	return ts
}

// TestEventTrigger (JOB-62): a matching event fires once per commit,
// a repeat does nothing, a non-matching one does nothing, and the
// command sees the event fields.
func TestEventTrigger(t *testing.T) {
	t.Parallel()
	c, _, dir := scanControllerYAML(t, eventTriggerYAML)
	ctx := t.Context()

	fireTriggerEvents(ctx, c, workflowRunItem("d1", "feature", "success", "aaa"))
	assert.Empty(t, triggerTickets(t, c.store, "green"), "other branch")

	fireTriggerEvents(ctx, c, workflowRunItem("d2", "master", "success", "bbb"), workflowRunItem("d3", "master", "success", "bbb"))
	ts := triggerTickets(t, c.store, "green")
	require.Len(t, ts, 1, "a redelivery of the same commit fires once")
	assert.Equal(t, domain.StatusClosed, ts[0].Status)
	b, err := os.ReadFile(filepath.Join(dir, "deployed"))
	require.NoError(t, err)
	assert.Equal(t, "deploy bbb\n", string(b))

	fireTriggerEvents(ctx, c, workflowRunItem("d4", "master", "success", "ccc"))
	assert.Len(t, triggerTickets(t, c.store, "green"), 2, "a new commit fires again")
	assert.Empty(t, triggerTickets(t, c.store, "red"), "success does not match red")
}

// TestEventTriggerFallback: an event and the fallback poll of the same
// thing fire once (the check key dedups); the poll runs only every
// fallback; with no event the poll still fires.
func TestEventTriggerFallback(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, eventTriggerYAML)
	ctx := t.Context()
	testutil.WriteText(t, filepath.Join(dir, "red"), "sha1\n")

	fireTriggerEvents(ctx, c, workflowRunItem("d1", "master", "failure", "sha1"))
	require.Len(t, triggerTickets(t, c.store, "red"), 1, "event fires")
	c.runTriggers(ctx, c.config())
	assert.Len(t, triggerTickets(t, c.store, "red"), 1, "the poll of the same key does not fire again")

	// Close it; a new failure arrives with no event. The poll waits for
	// the fallback interval.
	red := triggerTickets(t, c.store, "red")[0]
	storetest.Close(t, c.store, red.ID, "done")
	testutil.WriteText(t, filepath.Join(dir, "red"), "sha2\n")
	c.runTriggers(ctx, c.config())
	assert.Len(t, triggerTickets(t, c.store, "red"), 1, "within fallback: no poll")
	clk.advance(11 * time.Minute)
	c.runTriggers(ctx, c.config())
	assert.Len(t, triggerTickets(t, c.store, "red"), 2, "fallback poll fires without an event")
}

// TestEventTriggerCommandFails: a failing command leaves one open
// needs-human record that holds the trigger.
func TestEventTriggerCommandFails(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, eventTriggerYAML)
	ctx := t.Context()
	push := func(id, sha string) domain.InboxItem {
		p, _ := json.Marshal(map[string]any{"ref": "refs/heads/broken", "after": sha})
		return domain.InboxItem{Source: "github", DeliveryID: id, Kind: "push", RepoOrTeam: "acme/app", Payload: p}
	}

	fireTriggerEvents(ctx, c, push("p1", "s1"))
	ts := triggerTickets(t, c.store, "broken")
	require.Len(t, ts, 1)
	assert.Equal(t, domain.StatusOpen, ts[0].Status)
	assert.Contains(t, ts[0].Labels, triggers.NeedsHumanLabel)

	fireTriggerEvents(ctx, c, push("p2", "s2"))
	assert.Len(t, triggerTickets(t, c.store, "broken"), 1, "held while the failure is open")
	c.runTriggers(ctx, c.config())
	assert.Len(t, triggerTickets(t, c.store, "broken"), 1, "no when: never polled")
}

// TestTriggerCommandOffTick (JOB-103): a trigger command runs outside the
// pass via offpass.Calls. The pass files its record and returns; the record
// holds the trigger while the command runs and is closed when it ends.
func TestTriggerCommandOffTick(t *testing.T) {
	t.Parallel()
	const cmdYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
triggers:
  cmd:
    when: {open_below: 100}
    command: {run: "cat go; echo ran"}
`
	c, _, dir := offTickController(t, cmdYAML, io.Discard)
	ctx := t.Context()

	fifo := filepath.Join(dir, "go")
	require.NoError(t, exec.CommandContext(ctx, "mkfifo", fifo).Run())

	c.runTriggers(ctx, c.config())
	rs := triggerTickets(t, c.store, "cmd")
	require.Len(t, rs, 1, "the pass files the record without waiting")
	assert.Equal(t, domain.StatusOpen, rs[0].Status)

	c.runTriggers(ctx, c.config())
	assert.Len(t, triggerTickets(t, c.store, "cmd"), 1, "the open record holds the trigger")

	require.NoError(t, os.WriteFile(fifo, nil, 0o600))
	c.wg.Wait()
	rs = triggerTickets(t, c.store, "cmd")
	require.Len(t, rs, 1)
	assert.Equal(t, domain.StatusClosed, rs[0].Status)
}
