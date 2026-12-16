package runservice_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gateLinear serves ENG-5 for GetContext and IssueTitle with a configurable
// blocker and labels.
type gateLinear struct {
	mu      sync.Mutex
	blocker bool
	labels  []string
	reads   int
	titles  int
}

func (f *gateLinear) serve(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query string `json:"query"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.Contains(q.Query, "IssueTitle") {
			f.titles++
			_, _ = io.WriteString(w, `{"data":{"issue":{"title":"Fix login"}}}`)
			return
		}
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

func (f *gateLinear) counts() (reads, titles int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reads, f.titles
}

func newLinearRunHarness(t *testing.T) (*runservice.Live, store.Store, *config.Config, *gateLinear) {
	t.Helper()
	svc, st, _ := newRunService(t)
	fl := &gateLinear{}
	srv := fl.serve(t)
	svc.LinearClient = func(*config.Config, string) (*linear.Client, error) {
		return linear.New(srv.URL, apicall.Static("lin_api_x")), nil
	}
	svc.PollerContext = func(ctx context.Context) context.Context { return ctx }
	svc.RunWaits = func(context.Context, []domain.Ticket) ([]domain.ResourceWait, error) { return nil, nil }
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		Workflows: map[string]config.Workflow{"lw": {
			Vars: []string{"issue"}, Issue: "issue", Repo: "acme/app", Tracker: config.TrackerLinear, LinearWorkspace: "acme",
			Steps: []config.Step{{ID: "implement", Pool: "dev", Title: "Implement {{.issue}}", Prompt: "do {{.issue}}"}},
		}},
		Triggers: map[string]config.Trigger{"intake": {When: config.TriggerWhen{Scan: []config.ScanSignal{
			{Signal: config.SignalLinearIssueNoRun, Team: "ENG", SkipLabels: "Blocked, tracking"},
		}}}},
	}
	live := &runservice.Live{
		Service: svc,
		Config:  func() *config.Config { return cfg },
	}
	return live, st, cfg, fl
}

func runCount(t *testing.T, st store.Store) int {
	t.Helper()
	rs, err := st.List(t.Context(), store.Filter{Kind: domain.KindRun})
	require.NoError(t, err)
	return len(rs)
}

// TestRunStartEligibleGate (JOB-69): run start of a Linear workflow runs
// the intake gate. A blocked issue or one with a skip label is refused
// with the reason and no run; --force starts it; a repeated start with
// the key returns the open run without reading Linear again.
func TestRunStartEligibleGate(t *testing.T) {
	t.Parallel()
	live, st, _, fl := newLinearRunHarness(t)
	ctx := t.Context()
	admin := runservice.Scope{Admin: true, Actor: "admin", Project: "js"}
	start := func(force bool) (rpc.RunResult, error) {
		res, err := live.Start(ctx, admin, rpc.RunStartParams{
			Workflow: "lw", Vars: map[string]string{"issue": "ENG-5"}, Key: "linear-ENG-5", Force: force,
		})
		if err != nil {
			return rpc.RunResult{}, err
		}
		return res.(rpc.RunResult), nil
	}

	fl.set(true)
	_, err := start(false)
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Contains(t, err.Error(), "blocked by ENG-4")
	assert.Contains(t, err.Error(), "--force")
	assert.Zero(t, runCount(t, st))

	fl.set(false, "tracking")
	_, err = start(false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "label tracking is skipped")
	assert.Zero(t, runCount(t, st))

	fl.set(true)
	first, err := start(true)
	require.NoError(t, err)
	assert.False(t, first.Existing)
	assert.Equal(t, 1, runCount(t, st))

	reads, titles := fl.counts()
	again, err := start(false)
	require.NoError(t, err, "key reuse returns the open run")
	assert.True(t, again.Existing)
	assert.Equal(t, first.Run.ID, again.Run.ID)
	readsAfter, titlesAfter := fl.counts()
	assert.Equal(t, reads, readsAfter, "key reuse does not read Linear")
	assert.Equal(t, titles, titlesAfter, "key reuse does not re-read the title")

	// Eligible: starts without --force.
	fl.set(false)
	_, err = live.Cancel(ctx, runservice.Caller{Scope: admin}, rpc.RunCancelParams{ID: first.Run.ID})
	require.NoError(t, err)
	third, err := start(false)
	require.NoError(t, err)
	assert.False(t, third.Existing)
	assert.NotEqual(t, first.Run.ID, third.Run.ID)
}

// TestRunTitleLinear: a Linear run reads IssueTitle once, keeps the issue
// reference in meta, and a repeat start with the same key reuses the open
// run without another read.
func TestRunTitleLinear(t *testing.T) {
	t.Parallel()
	live, st, cfg, fl := newLinearRunHarness(t)
	ctx := t.Context()
	admin := runservice.Scope{Admin: true, Actor: "admin", Project: "js"}
	p := rpc.RunStartParams{Workflow: "lw", Vars: map[string]string{"issue": "ENG-5"}, Key: "ENG-5", Force: true}

	res, err := live.StartRun(ctx, cfg, admin, p, nil)
	require.NoError(t, err)
	first := res.(rpc.RunResult)
	assert.False(t, first.Existing)
	assert.Equal(t, 1, runCount(t, st))
	reads, titles := fl.counts()
	assert.Zero(t, reads)
	assert.Equal(t, 1, titles, "the run title is read")
	assert.Equal(t, "Fix login", first.Run.Title, "the run is titled with the issue's title")
	assert.Equal(t, "ENG-5", domain.MetaString(first.Run.Meta, "linear", "issue"), "the reference stays in meta")

	res, err = live.StartRun(ctx, cfg, admin, p, nil)
	require.NoError(t, err)
	again := res.(rpc.RunResult)
	assert.True(t, again.Existing)
	assert.Equal(t, first.Run.ID, again.Run.ID)
	_, titlesAfter := fl.counts()
	assert.Equal(t, 1, titlesAfter, "a repeated start returns the open run and reads nothing")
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

func newTitleHarness(t *testing.T) (*runservice.Service, store.Store, *config.Config, *titleGitHub) {
	t.Helper()
	svc, st, _ := newRunService(t)
	gh := &titleGitHub{reads: map[string]int{}}
	srv := httptest.NewServer(gh)
	t.Cleanup(srv.Close)
	svc.GitHubForRepo = func(*config.Config, string, string) (*github.Client, error) {
		return github.New(srv.URL, apicall.Static("ghp_x")), nil
	}
	svc.PollerContext = func(ctx context.Context) context.Context { return ctx }
	svc.RunWaits = func(context.Context, []domain.Ticket) ([]domain.ResourceWait, error) { return nil, nil }
	step := []config.Step{{ID: "work", Pool: "dev", Title: "Work", Prompt: "do it"}}
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		Workflows: map[string]config.Workflow{
			"pw":    {Vars: []string{"issue"}, Issue: "issue", Repo: "acme/app", Steps: step},
			"rv":    {Vars: []string{"pr"}, PR: "pr", Repo: "acme/app", Steps: step},
			"plain": {Steps: step},
		},
	}
	return svc, st, cfg, gh
}

func startTitled(t *testing.T, svc *runservice.Service, cfg *config.Config, p rpc.RunStartParams) domain.Ticket {
	t.Helper()
	admin := runservice.Scope{Admin: true, Actor: "admin", Project: "js"}
	res, err := svc.StartRun(t.Context(), cfg, admin, p, nil)
	require.NoError(t, err)
	return res.(rpc.RunResult).Run
}

func metaNumber(t *testing.T, r domain.Ticket, key string) float64 {
	t.Helper()
	var m map[string]map[string]any
	require.NoError(t, json.Unmarshal(r.Meta, &m))
	n, _ := m["github"][key].(float64)
	return n
}

// TestRunTitle (JOB-133): a run of an issue or PR workflow is titled with
// the source's own title, one line; the key and meta are unchanged.
func TestRunTitle(t *testing.T) {
	t.Parallel()
	svc, _, cfg, gh := newTitleHarness(t)

	r := startTitled(t, svc, cfg, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "issue-7"})
	assert.Equal(t, "Add a thing", r.Title)
	assert.Equal(t, 7, int(metaNumber(t, r, "issue")))
	f, err := domain.DecodeFields[domain.RunFields](r)
	require.NoError(t, err)
	assert.Equal(t, "issue-7", f.Key, "the dedup key does not depend on the title")

	// The open run for the key is returned without another read.
	again := startTitled(t, svc, cfg, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "issue-7"})
	assert.Equal(t, r.ID, again.ID)
	assert.Equal(t, 1, gh.count("/repos/acme/app/issues/7"))

	pr := startTitled(t, svc, cfg, rpc.RunStartParams{Workflow: "rv", Vars: map[string]string{"pr": "#12"}, Key: "pr-12"})
	assert.Equal(t, "fix: the thing", pr.Title)

	named := startTitled(t, svc, cfg, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "other", Title: "  Chosen  title "})
	assert.Equal(t, "Chosen title", named.Title, "an explicit title wins and is not read")
	assert.Equal(t, 1, gh.count("/repos/acme/app/issues/7"))

	plain := startTitled(t, svc, cfg, rpc.RunStartParams{Workflow: "plain", Key: "k"})
	assert.Equal(t, "Run plain k", plain.Title, "no source: the default title")
}

// A title that cannot be read does not stop the run: it is titled by its
// source.
func TestRunTitleFallback(t *testing.T) {
	t.Parallel()
	svc, _, cfg, gh := newTitleHarness(t)
	r := startTitled(t, svc, cfg, rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "99"}, Key: "issue-99"})
	assert.Equal(t, "Issue acme/app#99", r.Title)
	assert.Equal(t, 1, gh.count("/repos/acme/app/issues/99"))
	pr := startTitled(t, svc, cfg, rpc.RunStartParams{Workflow: "rv", Vars: map[string]string{"pr": "98"}, Key: "pr-98"})
	assert.Equal(t, "PR acme/app#98", pr.Title)
}

// In a pass the read runs off the tick: the start returns triggers.ErrCheckPending
// with the read noted, and the replay with its result starts the run.
func TestRunTitleOffTick(t *testing.T) {
	t.Parallel()
	svc, st, cfg, gh := newTitleHarness(t)
	ctx := t.Context()
	admin := runservice.Scope{Admin: true, Actor: "admin", Project: "js"}
	p := rpc.RunStartParams{Workflow: "pw", Vars: map[string]string{"issue": "7"}, Key: "issue-7"}

	cp := &triggers.Pass{}
	_, err := svc.StartRun(triggers.WithPass(ctx, cp), cfg, admin, p, nil)
	require.ErrorIs(t, err, triggers.ErrCheckPending)
	require.Len(t, cp.Need, 1)
	assert.Zero(t, gh.count("/repos/acme/app/issues/7"), "nothing is read inside the pass")
	assert.Zero(t, runCount(t, st))

	results := triggers.New(nil).RunChecks(ctx, cp.Need)
	res, err := svc.StartRun(triggers.WithPass(ctx, &triggers.Pass{Results: results}), cfg, admin, p, nil)
	require.NoError(t, err)
	assert.Equal(t, "Add a thing", res.(rpc.RunResult).Run.Title)
}

// A scan finding about an issue titles its run, whatever the workflow
// (triage), and the key stays scan:<signal>:<subject>.
func TestFindingTitle(t *testing.T) {
	t.Parallel()
	svc, _, cfg, _ := newTitleHarness(t)
	ctx := t.Context()
	admin := runservice.Scope{Admin: true, Actor: "admin", Project: "js"}
	tr := config.Trigger{
		When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalIssueNoRun, Repo: "acme/app"}, {Signal: config.SignalNeedsHuman}}},
		Run:  &config.TriggerRun{Workflow: "plain"},
	}
	fire := func(s triggers.Finding) domain.Ticket {
		t.Helper()
		p, meta, err := triggers.PlanFinding(cfg, "scan", tr, s, func(wf, key string) (string, error) {
			return svc.FindingTitle(ctx, cfg, tr, s, wf, key)
		})
		require.NoError(t, err)
		res, err := svc.StartRun(ctx, cfg, admin, p, map[string]any{triggers.Pack: meta})
		require.NoError(t, err)
		return res.(rpc.RunResult).Run
	}

	run := fire(triggers.Finding{Signal: config.SignalIssueNoRun, Subject: "7", Detail: "open, no run"})
	assert.Equal(t, "Add a thing", run.Title)
	assert.Equal(t, "scan:issue_no_run:7", strings.TrimPrefix(domain.MetaString(run.Meta, triggers.Pack, "key"), "scan/"))

	stuck := fire(triggers.Finding{Signal: config.SignalNeedsHuman, Subject: "js-1", Detail: "stuck"})
	assert.Equal(t, "Run plain scan:needs_human:js-1", stuck.Title, "stuck work keeps its descriptive title")
}
