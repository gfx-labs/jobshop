package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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
	require.NoError(t, os.WriteFile(tokFile, []byte("lin_api_x\n"), 0o600))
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
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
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
	_, err = start(false)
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

// failThread fails Thread for the ticket ids in bad.
type failThread struct {
	store.Store
	bad map[string]bool
}

func (f *failThread) Thread(ctx context.Context, id string, p store.Parts) (store.Thread, error) {
	if f.bad[id] {
		return store.Thread{}, errors.New("disk gone")
	}
	return f.Store.Thread(ctx, id, p)
}

// TestRunLinksPRUnavailable: a step whose comments cannot be read, or a run
// with no step to read, is "unavailable" when no PR is found, not "none".
// A PR found elsewhere still links and the read error does not fail the
// call (#1294).
func TestRunLinksPRUnavailable(t *testing.T) {
	c, _, _ := scanController(t)
	ctx := t.Context()
	run, err := store.Create(ctx, c.store, "controller", store.NewTicket{Project: "js", Kind: domain.KindRun, Title: "r", Fields: []byte(`{"workflow":"pr","state":"running"}`)})
	require.NoError(t, err)
	mk := func(title string) domain.Ticket {
		s, err := store.Create(ctx, c.store, "controller", store.NewTicket{Project: "js", Kind: domain.KindTask, Title: title, Pool: "dev"})
		require.NoError(t, err)
		return s
	}
	good, bad := mk("good"), mk("bad")
	fail := &failThread{Store: c.store, bad: map[string]bool{}}
	c.store = fail

	_, state, err := c.runLinks(ctx, run, []domain.Ticket{good})
	require.NoError(t, err)
	assert.Equal(t, rpc.PRNone, state, "read fine, no PR")

	_, state, err = c.runLinks(ctx, run, nil)
	require.NoError(t, err)
	assert.Equal(t, rpc.PRUnavailable, state, "no step to read")

	fail.bad[bad.ID] = true
	links, state, err := c.runLinks(ctx, run, []domain.Ticket{good, bad})
	require.NoError(t, err, "a read error does not fail run.show")
	assert.Empty(t, links)
	assert.Equal(t, rpc.PRUnavailable, state)

	_, err = store.AddComment(ctx, c.store, "controller", good.ID, "PR https://github.com/acme/widget/pull/7 head abc")
	require.NoError(t, err)
	links, state, err = c.runLinks(ctx, run, []domain.Ticket{good, bad})
	require.NoError(t, err)
	assert.Equal(t, []string{"https://github.com/acme/widget/pull/7"}, links)
	assert.Equal(t, rpc.PRLinked, state, "a PR found is linked whatever failed")

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = c.runLinks(cancelled, run, []domain.Ticket{bad})
	assert.Error(t, err, "a cancelled caller is an error")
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
	require.NoError(t, os.WriteFile(pat, []byte("ghp_x\n"), 0o600))
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"me": {Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"acme/*"}, APIURL: srv.URL}}
	step := []config.Step{{ID: "work", Pool: "dev", Title: "Work", Prompt: "do it"}}
	cfg.Workflows = map[string]config.Workflow{
		"pw":    {Vars: []string{"issue"}, Issue: "issue", Repo: "acme/app", Steps: step},
		"rv":    {Vars: []string{"pr"}, PR: "pr", Repo: "acme/app", Steps: step},
		"plain": {Steps: step},
	}
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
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

// TestRebaseMergeState: a rebase close on a step whose run's PR is dirty
// routes back without a failure, a clean PR counts a failure with a
// comment, and an unreadable PR keeps the rebase (#511).
func TestRebaseMergeState(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		prs      map[int]github.Pull
		failures int
		comment  bool
	}{
		{"dirty", map[int]github.Pull{300: {Number: 300, MergeableState: "dirty"}}, 0, false},
		{"behind", map[int]github.Pull{300: {Number: 300, MergeableState: "behind"}}, 0, false},
		{"clean", map[int]github.Pull{300: {Number: 300, MergeableState: "clean"}}, 1, true},
		{"read error", nil, 0, false},
		{"unknown", map[int]github.Pull{300: {Number: 300, MergeableState: "unknown"}}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, _, fa := activityController(t)
			c.activitySrc = &fakeReverts{fakeActivity: fa, prs: tc.prs}
			run := mkTicket(t, c, store.NewTicket{
				Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`),
				Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":511}}`),
			})
			impl := mkTicket(t, c, store.NewTicket{
				Kind: domain.KindStep, Title: "implement", ParentID: run.ID,
				Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
			})
			review := mkTicket(t, c, store.NewTicket{
				Kind: domain.KindStep, Title: "review-merge", ParentID: run.ID,
				Fields: json.RawMessage(`{"step":"review-merge","run":"` + run.ID + `"}`),
			})
			_, err := store.AddComment(t.Context(), c.store, "s1", impl.ID, "PR https://github.com/gfx-labs/jobshop/pull/300 head abc")
			require.NoError(t, err)

			res, why := c.rebaseResolution(t.Context(), review)
			got, err := store.Close(t.Context(), c.store, "admin", review.ID, nil, res)
			require.NoError(t, err)
			sf, err := domain.DecodeFields[domain.StepFields](got)
			require.NoError(t, err)
			assert.Equal(t, tc.failures, sf.Failures)
			assert.Equal(t, tc.comment, strings.HasPrefix(why, "close -r rebase counted as failed"))
		})
	}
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
	cs, err := store.Comments(t.Context(), c.store, id)
	require.NoError(t, err)
	var out []string
	for _, cm := range cs {
		if cm.Author == "controller" {
			out = append(out, cm.Body)
		}
	}
	return out
}

const ghMeta = `{"github":{"repo":"gfx-labs/jobshop","issue":1251}}`

func TestExistingPRsAtClaim(t *testing.T) {
	t.Parallel()
	other := github.PullSummary{Number: 1252, Title: "fix: the thing (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1252", Head: "issue-1251", Open: true}
	for _, tc := range []struct {
		name     string
		pulls    []github.PullSummary
		meta     string
		workflow string
		first    string   // prefix of the first line
		contains []string // anywhere in the comment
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
			name: "closed unmerged is skipped", meta: ghMeta, workflow: "pr-work",
			pulls: []github.PullSummary{{Number: 1249, Title: "x (#1251)"}},
			first: "Existing PR check: no open or merged PR",
		},
		{
			name: "linear key in the branch", workflow: "pr-work-linear",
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
			c, fa := prController(t)
			c.activitySrc = &fakePulls{fakeActivity: fa, pulls: tc.pulls}
			step := implementStep(t, c, tc.workflow, tc.meta)

			_, err := c.claim(t.Context(), scope{actor: "s1", session: "s1", pool: "dev"}, rpc.ClaimParams{ID: step.ID})
			require.NoError(t, err)

			got := controllerComments(t, c, step.ID)
			require.Len(t, got, 1)
			assert.True(t, strings.HasPrefix(got[0], tc.first), got[0])
			for _, s := range tc.contains {
				assert.Contains(t, got[0], s)
			}
			if strings.HasPrefix(tc.first, "Open PR") {
				assert.Equal(t, 1, strings.Count(strings.Split(got[0], "\n")[0], "Open PR"), "the first line carries the warning")
			}
		})
	}
}

func TestExistingPRsIgnored(t *testing.T) {
	t.Parallel()
	c, fa := prController(t)
	src := &fakePulls{fakeActivity: fa, pulls: []github.PullSummary{{Number: 1252, Title: "x (#1251)", Open: true}}}
	c.activitySrc = src

	// Not an implement step, not a pr-work run, a read error: no comment, no failure.
	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`), Meta: json.RawMessage(ghMeta),
	})
	route := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "route", ParentID: run.ID, Pool: "dev",
		Fields: json.RawMessage(`{"step":"route","run":"` + run.ID + `"}`),
	})
	other := implementStep(t, c, "ci-repair", ghMeta)
	failing := implementStep(t, c, "pr-work", ghMeta)
	src.err = errors.New("rate limited")

	for _, id := range []string{route.ID, other.ID, failing.ID} {
		_, err := c.claim(t.Context(), scope{actor: "s1", session: "s1", pool: "dev"}, rpc.ClaimParams{ID: id})
		require.NoError(t, err, "the check never blocks a claim")
		assert.Empty(t, controllerComments(t, c, id))
	}
}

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
