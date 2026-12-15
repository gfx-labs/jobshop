package control

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gateLinear serves ENG-5 for GetContext with a state, labels and an
// optional blocker the test sets.
type gateLinear struct {
	mu      sync.Mutex
	blocker bool
	labels  []string
	reads   int
}

func (f *gateLinear) serve(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query string `json:"query"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		f.mu.Lock()
		defer f.mu.Unlock()
		f.reads++
		var inv []any
		if f.blocker {
			inv = append(inv, map[string]any{"type": "blocks", "issue": map[string]any{"identifier": "ENG-4", "title": "first", "state": map[string]any{"name": "Todo", "type": "unstarted"}}})
		}
		var ls []any
		for _, l := range f.labels {
			ls = append(ls, map[string]any{"name": l})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issue": map[string]any{
			"id": "iss-5", "identifier": "ENG-5", "title": "Fix login", "description": "d",
			"state":            map[string]any{"id": "s", "name": "Todo", "type": "unstarted"},
			"team":             map[string]any{"id": "t", "key": "ENG"},
			"labels":           map[string]any{"nodes": ls},
			"children":         map[string]any{"nodes": []any{}},
			"relations":        map[string]any{"nodes": []any{}},
			"inverseRelations": map[string]any{"nodes": inv},
			"comments":         map[string]any{"nodes": []any{}},
		}}})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (f *gateLinear) set(blocker bool, labels ...string) {
	f.mu.Lock()
	f.blocker, f.labels = blocker, labels
	f.mu.Unlock()
}

// TestRunStartEligibleGate (JOB-69): run start of a Linear workflow runs
// the intake gate. A blocked issue or one with a skip label is refused
// with the reason and no run; --force starts it; a repeated start with
// the key returns the open run without reading Linear again.
func TestRunStartEligibleGate(t *testing.T) {
	t.Parallel()
	c, _, _ := subController(t)
	tokFile := filepath.Join(t.TempDir(), "tok")
	testutil.WriteText(t, tokFile, "lin_api_x\n")
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"ENG"}}}
	cfg.Workflows = map[string]config.Workflow{"lw": {
		Vars: []string{"issue"}, Issue: "issue", Repo: "acme/app", Tracker: config.TrackerLinear, LinearWorkspace: "acme",
		Steps: []config.Step{{ID: "implement", Pool: "dev", Title: "Implement {{.issue}}", Prompt: "do {{.issue}}"}},
	}}
	cfg.Triggers = map[string]config.Trigger{"intake": {When: config.TriggerWhen{Scan: []config.ScanSignal{
		{Signal: config.SignalLinearIssueNoRun, Team: "ENG", SkipLabels: "Blocked, tracking"},
	}}}}
	cfg.Hooks = nil
	installConfig(t, c, &cfg)
	f := &gateLinear{}
	c.minter, c.linearURL = identity.NewMinter(), f.serve(t).URL
	admin := scope{admin: true, actor: "admin"}
	start := func(force bool) (rpc.RunResult, error) {
		res, err := c.runStart(t.Context(), admin, rpc.RunStartParams{Workflow: "lw", Vars: map[string]string{"issue": "ENG-5"}, Key: "linear-ENG-5", Force: force})
		if err != nil {
			return rpc.RunResult{}, err
		}
		return res.(rpc.RunResult), nil
	}

	f.set(true)
	_, err := start(false)
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Contains(t, err.Error(), "blocked by ENG-4")
	assert.Contains(t, err.Error(), "--force")
	assert.Zero(t, runCount(t, c))

	f.set(false, "tracking")
	_, err = start(false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "label tracking is skipped")
	assert.Zero(t, runCount(t, c))

	f.set(true)
	first, err := start(true)
	require.NoError(t, err)
	assert.False(t, first.Existing)
	assert.Equal(t, 1, runCount(t, c))

	f.mu.Lock()
	reads := f.reads
	f.mu.Unlock()
	again, err := start(false)
	require.NoError(t, err, "key reuse returns the open run")
	assert.True(t, again.Existing)
	assert.Equal(t, first.Run.ID, again.Run.ID)
	f.mu.Lock()
	assert.Equal(t, reads, f.reads, "key reuse does not read Linear")
	f.mu.Unlock()

	// Eligible: starts without --force.
	f.set(false)
	_, err = c.runCancel(t.Context(), admin, rpc.RunCancelParams{ID: first.Run.ID})
	require.NoError(t, err)
	third, err := start(false)
	require.NoError(t, err)
	assert.False(t, third.Existing)
	assert.NotEqual(t, first.Run.ID, third.Run.ID)
}

// titleGitHub serves issue and PR titles of acme/app and counts reads.
type titleGitHub struct {
	mu    sync.Mutex
	reads map[string]int
}

func (g *titleGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	g.reads[r.URL.Path]++
	g.mu.Unlock()
	switch r.URL.Path {
	case "/repos/acme/app/issues/7":
		_, _ = w.Write([]byte(`{"number":7,"title":"Add  a\nthing"}`))
	case "/repos/acme/app/pulls/12":
		_, _ = w.Write([]byte(`{"number":12,"title":"fix: the thing"}`))
	default:
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"message":"Not Found"}`))
	}
}

func (g *titleGitHub) count(path string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reads[path]
}

func titleController(t *testing.T) (*Controller, *titleGitHub) {
	t.Helper()
	c, _, _ := subController(t)
	gh := &titleGitHub{reads: map[string]int{}}
	srv := httptest.NewServer(gh)
	t.Cleanup(srv.Close)
	pat := filepath.Join(t.TempDir(), "pat")
	testutil.WriteText(t, pat, "ghp_x\n")
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"me": {Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"acme/*"}, APIURL: srv.URL}}
	step := []config.Step{{ID: "work", Pool: "dev", Title: "Work", Prompt: "do it"}}
	cfg.Workflows = map[string]config.Workflow{
		"pw":    {Vars: []string{"issue"}, Issue: "issue", Repo: "acme/app", Steps: step},
		"rv":    {Vars: []string{"pr"}, PR: "pr", Repo: "acme/app", Steps: step},
		"plain": {Steps: step},
	}
	installConfig(t, c, &cfg)
	c.minter = identity.NewMinter()
	return c, gh
}

func startTitled(t *testing.T, c *Controller, p rpc.RunStartParams) domain.Ticket {
	t.Helper()
	res, err := c.startRun(t.Context(), c.config(), scope{admin: true, actor: "admin"}, p, nil)
	require.NoError(t, err)
	return res.(rpc.RunResult).Run
}

// TestRunTitle (JOB-133): a run of an issue or PR workflow is titled with
// the source's own title, one line; the key and meta are unchanged.
func TestRunTitle(t *testing.T) {
	t.Parallel()
	c, gh := titleController(t)

	r := startTitled(t, c, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "issue-7"})
	assert.Equal(t, "Add a thing", r.Title)
	assert.Equal(t, 7, int(metaNumber(t, r, "issue")))
	f, err := domain.DecodeFields[domain.RunFields](r)
	require.NoError(t, err)
	assert.Equal(t, "issue-7", f.Key, "the dedup key does not depend on the title")

	// The open run for the key is returned without another read.
	again := startTitled(t, c, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "issue-7"})
	assert.Equal(t, r.ID, again.ID)
	assert.Equal(t, 1, gh.count("/repos/acme/app/issues/7"))

	pr := startTitled(t, c, rpc.RunStartParams{Workflow: "rv", Vars: map[string]string{"pr": "#12"}, Key: "pr-12"})
	assert.Equal(t, "fix: the thing", pr.Title)

	named := startTitled(t, c, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "other", Title: "  Chosen  title "})
	assert.Equal(t, "Chosen title", named.Title, "an explicit title wins and is not read")
	assert.Equal(t, 1, gh.count("/repos/acme/app/issues/7"))

	plain := startTitled(t, c, rpc.RunStartParams{Workflow: "plain", Key: "k"})
	assert.Equal(t, "Run plain k", plain.Title, "no source: the default title")
}

// A title that cannot be read does not stop the run: it is titled by its
// source.
func TestRunTitleFallback(t *testing.T) {
	t.Parallel()
	c, gh := titleController(t)
	r := startTitled(t, c, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "99"}, Key: "issue-99"})
	assert.Equal(t, "Issue acme/app#99", r.Title)
	assert.Equal(t, 1, gh.count("/repos/acme/app/issues/99"))
	pr := startTitled(t, c, rpc.RunStartParams{Workflow: "rv", Vars: map[string]string{"pr": "98"}, Key: "pr-98"})
	assert.Equal(t, "PR acme/app#98", pr.Title)
}

// In a pass the read runs off the tick: the start returns triggers.ErrCheckPending
// with the read noted, and the replay with its result starts the run.
func TestRunTitleOffTick(t *testing.T) {
	t.Parallel()
	c, gh := titleController(t)
	p := rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "issue-7"}
	cp := &triggers.Pass{}
	_, err := c.startRun(triggers.WithPass(t.Context(), cp), c.config(), scope{admin: true, actor: "admin"}, p, nil)
	require.ErrorIs(t, err, triggers.ErrCheckPending)
	require.Len(t, cp.Need, 1)
	assert.Zero(t, gh.count("/repos/acme/app/issues/7"), "nothing is read inside the pass")
	assert.Zero(t, runCount(t, c))

	results := c.triggerEngine().RunChecks(t.Context(), cp.Need)
	res, err := c.startRun(triggers.WithPass(t.Context(), &triggers.Pass{Results: results}), c.config(), scope{admin: true, actor: "admin"}, p, nil)
	require.NoError(t, err)
	assert.Equal(t, "Add a thing", res.(rpc.RunResult).Run.Title)
}

// A scan finding about an issue titles its run, whatever the workflow
// (triage), and the key stays scan:<signal>:<subject>.
func TestFindingTitle(t *testing.T) {
	t.Parallel()
	c, _ := titleController(t)
	tr := config.Trigger{
		When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalIssueNoRun, Repo: "acme/app"}, {Signal: config.SignalNeedsHuman}}},
		Run:  &config.TriggerRun{Workflow: "plain"},
	}
	cfg := c.config()
	run, _, err := c.fireFinding(t.Context(), cfg, "scan", tr, triggers.Finding{Signal: config.SignalIssueNoRun, Subject: "7", Detail: "open, no run"})
	require.NoError(t, err)
	assert.Equal(t, "Add a thing", run.Title)
	assert.Equal(t, "scan:issue_no_run:7", metaString(run.Meta, triggerPack, "key")[len("scan/"):])

	stuck, _, err := c.fireFinding(t.Context(), cfg, "scan", tr, triggers.Finding{Signal: config.SignalNeedsHuman, Subject: "js-1", Detail: "stuck"})
	require.NoError(t, err)
	assert.Equal(t, "Run plain scan:needs_human:js-1", stuck.Title, "stuck work keeps its descriptive title")
}

func metaNumber(t *testing.T, r domain.Ticket, key string) float64 {
	t.Helper()
	var m map[string]map[string]any
	require.NoError(t, json.Unmarshal(r.Meta, &m))
	n, _ := m["github"][key].(float64)
	return n
}

// fakeReverts is fakeActivity plus the PR reads revert detection needs.
type fakeReverts struct {
	*fakeActivity
	prs     map[int]github.Pull
	commits map[string][]int
}

func (f *fakeReverts) PullRequest(_ context.Context, _ string, n int) (github.Pull, error) {
	pr, ok := f.prs[n]
	if !ok {
		return github.Pull{}, fmt.Errorf("no PR %d", n)
	}
	return pr, nil
}

func (f *fakeReverts) CommitPulls(_ context.Context, _, sha string) ([]int, error) {
	return f.commits[sha], nil
}

const revRepo = "gfx-labs/jobshop"

func mergeItem(id string, n int, at time.Time) rpc.ActivityItem {
	return ghItem(revRepo, id, "merge", "elee1766", fmt.Sprint(n), at)
}

func revertLearnings(t *testing.T, c *Controller) []domain.Learning {
	t.Helper()
	ls, err := knowledge.ListLearnings(t.Context(), c.store, store.LearningFilter{Kind: domain.LearningCorrection})
	require.NoError(t, err)
	return ls
}

func TestRevertLearning(t *testing.T) {
	t.Parallel()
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

	src := &fakeReverts{
		fakeActivity: fa,
		prs: map[int]github.Pull{
			268: {Number: 268, Title: "recall (#265)", Merged: true, MergeCommitSHA: "aaaa1111bbbb"},
			270: {Number: 270, Title: "other fix", Body: "plain change", Merged: true, MergeCommitSHA: "cccc"},
			271: {Number: 271, Title: `Revert "recall (#265)"`, Body: "This reverts commit aaaa1111bbbb.\n\nbroke deploy", Merged: true, HTMLURL: "https://github.com/gfx-labs/jobshop/pull/271"},
			// A PR jobshop did not merge, and its revert.
			280: {Number: 280, Title: "manual", Merged: true, MergeCommitSHA: "dddd"},
			281: {Number: 281, Title: `Revert "manual"`, Body: "Reverts gfx-labs/jobshop#280", Merged: true},
		},
		commits: map[string][]int{"aaaa1111bbbb": {268}},
	}
	c.activitySrc = src
	fa.gh[revRepo] = []rpc.ActivityItem{
		mergeItem("m270", 270, now.Add(-3*time.Minute)),
		mergeItem("m281", 281, now.Add(-2*time.Minute)),
	}
	c.pollActivity(t, src)
	assert.Empty(t, revertLearnings(t, c), "a non-revert and a revert of a non-jobshop PR record nothing")

	fa.gh[revRepo] = append(fa.gh[revRepo], mergeItem("m271", 271, now.Add(-time.Minute)))
	c.pollActivity(t, src)
	ls := revertLearnings(t, c)
	require.Len(t, ls, 1)
	l := ls[0]
	assert.Equal(t, run.ID, l.Ticket)
	assert.Equal(t, domain.LearningSourceController, l.Source)
	assert.Equal(t, "repo:"+revRepo, l.Scope)
	assert.Contains(t, l.Summary, "PR #268 for issue #265")
	assert.Contains(t, l.Summary, "reverted by PR #271")
	assert.Contains(t, l.Fix, "broke deploy")

	// Seen again (cache lost, the event re-listed): still one learning.
	c.forgetActivity(t)
	c.pollActivity(t, src)
	assert.Len(t, revertLearnings(t, c), 1, "a revert is recorded once")
}

// fakePulls is a fake GitHub observe source: the PR list of one repo.
type fakePulls struct {
	*fakeActivity
	pulls []github.PullSummary
	err   error
	calls int
}

func (f *fakePulls) ListPulls(context.Context, string) ([]github.PullSummary, error) {
	f.calls++
	return f.pulls, f.err
}

var _ activity.Source = (*fakePulls)(nil)

// implementStep makes a pr-work run for meta and its implement step.
func implementStep(t *testing.T, c *Controller, workflow, meta string) domain.Ticket {
	t.Helper()
	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"` + workflow + `","state":"running"}`),
		Meta: json.RawMessage(meta),
	})
	return mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "implement", ParentID: run.ID, Pool: "dev",
		Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
	})
}

// controllerComments are the controller's comments on id.
func controllerComments(t *testing.T, c *Controller, id string) []string {
	t.Helper()
	cs := mustComments(t, c, id)
	var out []string
	for _, cm := range cs {
		if cm.Author == "controller" {
			out = append(out, cm.Body)
		}
	}
	return out
}

const ghMeta = `{"github":{"repo":"gfx-labs/jobshop","issue":1251}}`

func TestExistingPRsAtPRRecord(t *testing.T) {
	t.Parallel()
	c, fa := prController(t)
	mine := github.PullSummary{Number: 1260, Title: "mine (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1260", Open: true}
	src := &fakePulls{fakeActivity: fa, pulls: []github.PullSummary{mine}}
	c.activitySrc = src
	step := implementStep(t, c, "pr-work", ghMeta)
	sc := scope{actor: "s1", session: "s1", pool: "dev"}

	_, err := c.claim(t.Context(), sc, rpc.ClaimParams{ID: step.ID})
	require.NoError(t, err)
	got := controllerComments(t, c, step.ID)
	require.Len(t, got, 1, "the claim found a PR already: it is another session's")
	assert.True(t, strings.HasPrefix(got[0], "Open PR from another session"))

	// The step records its own PR; the only PR that names the issue is now its own.
	src.pulls = []github.PullSummary{mine}
	_, err = c.comment(t.Context(), sc, rpc.CommentParams{ID: step.ID, Body: "PR https://github.com/gfx-labs/jobshop/pull/1260"})
	require.NoError(t, err)
	assert.Len(t, controllerComments(t, c, step.ID), 1, "own PR only: nothing new at the PR record")

	// Another session's PR appears before the push is recorded.
	rival := github.PullSummary{Number: 1261, Title: "rival (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1261", Head: "issue-1251-b", Open: true}
	src.pulls = []github.PullSummary{mine, rival}
	_, err = c.comment(t.Context(), sc, rpc.CommentParams{ID: step.ID, Body: "no PR link here"})
	require.NoError(t, err)
	assert.Len(t, controllerComments(t, c, step.ID), 1, "a comment without a PR link does not read GitHub")
	calls := src.calls
	_, err = c.comment(t.Context(), sc, rpc.CommentParams{ID: step.ID, Body: "PR https://github.com/gfx-labs/jobshop/pull/1260 head abc"})
	require.NoError(t, err)
	assert.Equal(t, calls+1, src.calls)
	got = controllerComments(t, c, step.ID)
	require.Len(t, got, 2)
	assert.True(t, strings.HasPrefix(got[1], "Open PR from another session already names #1251"), got[1])
	assert.Contains(t, got[1], "- open #1260 (this run)")
	assert.Contains(t, got[1], "- open #1261:")

	// The close with outcome pr checks again; an unchanged answer adds nothing.
	_, err = c.closeTicket(t.Context(), sc, rpc.CloseParams{Resolution: "done", Outcome: "pr", ID: step.ID})
	require.NoError(t, err)
	assert.Len(t, controllerComments(t, c, step.ID), 2)
}

// prController is an activity controller with the metrics claims and
// closes count into.
func prController(t *testing.T) (*Controller, *fakeActivity) {
	t.Helper()
	c, _, fa := activityController(t)
	m, err := telemetry.NewMetricsFor(nil)
	require.NoError(t, err)
	c.metrics = m
	return c, fa
}
