package tracker_test

import (
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type triggerHost struct {
	triggers.Host
	cfg *config.Config
	st  store.Store
	now func() time.Time
	log *slog.Logger
}

func (h triggerHost) Config() *config.Config { return h.cfg }
func (h triggerHost) Store() store.Store     { return h.st }
func (h triggerHost) Now() time.Time         { return h.now() }
func (h triggerHost) Log() *slog.Logger      { return h.log }

func newTracker(t *testing.T) (*tracker.Service, store.Store) {
	t.Helper()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	cfg := &config.Config{
		Workflows: map[string]config.Workflow{"pr-work": {Repo: "gfx-labs/jobshop"}},
		Activity:  &config.Activity{Repos: []string{"gfx-labs/acphost"}},
	}
	svc := tracker.New(tracker.Dependencies{
		Root: config.Root{Dir: dir},
		Host: triggerHost{cfg: cfg, st: st, now: clk.Now, log: testutil.DiscardLog()},
	})
	return svc, st
}

func TestBrowseScopeAndRefusedRepo(t *testing.T) {
	t.Parallel()
	svc, _ := newTracker(t)
	res := svc.Browse.Scope()
	assert.Equal(t, []rpc.BrowseGitHubScope{{Repo: "gfx-labs/acphost"}, {Repo: "gfx-labs/jobshop"}}, res.GitHub)
	assert.Empty(t, res.Linear)
	assert.False(t, res.Writes.Enabled)

	_, err := svc.Browse.List(t.Context(), rpc.BrowseListParams{Provider: rpc.BrowseGitHub, Scope: "other/repo"})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

func TestBrowseRunLinks(t *testing.T) {
	t.Parallel()
	svc, st := newTracker(t)
	ctx := t.Context()
	run := storetest.CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindRun, Title: "implement 255",
		Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":255},"linear":{"issue":"JOB-163"}}`),
	})
	storetest.CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindStep, Title: "step", ParentID: run.ID,
		Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","pr":"260"}}`),
	})

	gh := svc.BrowseRuns(ctx, rpc.BrowseItem{Provider: rpc.BrowseGitHub, Ref: "gfx-labs/jobshop#255", Kind: "issue"}, nil)
	assert.Equal(t, []rpc.BrowseLinked{{Kind: "run", Ref: run.ID, Title: "implement 255", State: "running", Relation: "run"}}, gh)
	pr := svc.BrowseRuns(ctx, rpc.BrowseItem{Provider: rpc.BrowseGitHub, Ref: "gfx-labs/jobshop#260", Kind: "pr"}, nil)
	require.Len(t, pr, 1)
	assert.Equal(t, run.ID, pr[0].Ref, "a step's link is its run")
	lin := svc.BrowseRuns(ctx, rpc.BrowseItem{Provider: rpc.BrowseLinear, Ref: "JOB-163"}, nil)
	require.Len(t, lin, 1)
	assert.Equal(t, run.ID, lin[0].Ref)

	assert.Empty(t, svc.BrowseRuns(ctx, rpc.BrowseItem{Provider: rpc.BrowseGitHub, Ref: "gfx-labs/jobshop#9"}, nil))
	assert.Empty(t, svc.BrowseRuns(ctx, rpc.BrowseItem{Provider: rpc.BrowseLinear, Ref: "JOB-9"}, nil))
	assert.Empty(t, svc.BrowseRuns(ctx, rpc.BrowseItem{Provider: rpc.BrowseGitHub, Ref: "not-a-ref"}, nil))
}

func TestBrowseRunLinksWithoutMeta(t *testing.T) {
	t.Parallel()
	svc, st := newTracker(t)
	ctx := t.Context()
	mk := func(title, fields string) domain.Ticket {
		return storetest.CreateTicket(t, st, store.NewTicket{Kind: domain.KindRun, Title: title, Fields: json.RawMessage(fields)})
	}
	ship := mk("Run pr-work 75", `{"workflow":"pr-work","state":"running","vars":{"pr":"75","head":"abc"}}`)
	review := mk(`Review [jobshop#75](https://github.com/gfx-labs/jobshop/pull/75): fix\(desk\): links (JOB-77)`, `{"workflow":"gone","state":"done","vars":{"subject":"75@abc"}}`)
	implement := mk("Implement [JOB-77](https://linear.app/gfx-labs/issue/JOB-77/desk-links)", `{"workflow":"gone","state":"done"}`)
	mk("Run pr-work 750", `{"workflow":"pr-work","state":"running","vars":{"pr":"750"}}`)

	ids := func(links []rpc.BrowseLinked) (out []string) {
		for _, l := range links {
			out = append(out, l.Ref+" "+l.Relation)
		}
		return out
	}
	pr := rpc.BrowseItem{Provider: rpc.BrowseGitHub, Ref: "gfx-labs/jobshop#75", Kind: "pr"}
	assert.ElementsMatch(t, []string{ship.ID + " run", review.ID + " run"}, ids(svc.BrowseRuns(ctx, pr, nil)))

	withIssue := svc.BrowseRuns(ctx, pr, []rpc.BrowseLinked{{Kind: "issue", Ref: "JOB-77", Relation: "mentions"}})
	require.Len(t, withIssue, 3)
	assert.Equal(t, rpc.BrowseLinked{Kind: "run", Ref: implement.ID, Title: implement.Title, State: "done", Relation: "via JOB-77"}, withIssue[2])

	issue := svc.BrowseRuns(ctx, rpc.BrowseItem{Provider: rpc.BrowseLinear, Ref: "JOB-77"}, []rpc.BrowseLinked{
		{Kind: "pr", Ref: "gfx-labs/jobshop#75", Relation: "attached"},
		{Kind: "issue", Ref: "JOB-1", Relation: "blocks"},
	})
	assert.Equal(t, implement.ID+" run", ids(issue)[0])
	assert.ElementsMatch(t, []string{ship.ID + " via gfx-labs/jobshop#75", review.ID + " via gfx-labs/jobshop#75"}, ids(issue)[1:])
}

func TestBrowseRevisionFollowsActivity(t *testing.T) {
	t.Parallel()
	svc, _ := newTracker(t)
	before := svc.Browse.Revision()
	svc.BrowseChanged(nil)
	assert.Equal(t, before, svc.Browse.Revision())

	at := time.Unix(1700000000, 0)
	svc.BrowseChanged([]rpc.ActivityItem{
		{ID: "gh:1", Source: rpc.ActivityGitHub, Repo: "gfx-labs/jobshop", Kind: "pr", At: at},
		{ID: "gh:2", Source: rpc.ActivityGitHub, Repo: "gfx-labs/jobshop", Kind: "pr", At: at},
		{Source: rpc.ActivityLinear, Repo: "JOB", Kind: "comment", At: at},
	})
	assert.Equal(t, before+2, svc.Browse.Revision(), "once per repo or team")
	assert.Equal(t, svc.Browse.Revision(), svc.Browse.Scope().Revision)
}

func TestLinearIntakeRPC(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	cfg := &config.Config{
		Triggers: map[string]config.Trigger{
			"scan": {When: config.TriggerWhen{Scan: []config.ScanSignal{
				{Signal: config.SignalLinearIssueNoRun, Team: "ENG", States: "Todo, Backlog"},
			}}},
		},
	}
	svc := tracker.New(tracker.Dependencies{
		Root: config.Root{Dir: dir},
		Host: triggerHost{cfg: cfg, st: st, now: clk.Now, log: testutil.DiscardLog()},
	})

	res, err := svc.LinearIntake(rpc.LinearIntakeParams{Team: "eng"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true, States: []string{"Todo", "Backlog"}}, res)

	res, err = svc.LinearIntake(rpc.LinearIntakeParams{Team: "OPS"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{}, res)

	_, err = svc.LinearIntake(rpc.LinearIntakeParams{})
	require.ErrorIs(t, err, domain.ErrInvalid)

	cfg.Triggers["scan"] = config.Trigger{When: config.TriggerWhen{Scan: []config.ScanSignal{
		{Signal: config.SignalLinearIssueNoRun, Team: "ENG"},
	}}}
	res, err = svc.LinearIntake(rpc.LinearIntakeParams{Team: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true}, res)
}
