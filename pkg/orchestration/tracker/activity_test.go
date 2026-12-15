package tracker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const activityYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %q}
  plan: {agent: fake, dir: %q, admin: [activity]}
workflows:
  pr-work:
    vars: [issue]
    issue: issue
    repo: gfx-labs/jobshop
    steps:
      - {id: implement, pool: dev, title: "Implement #{{.issue}}", prompt: "do it"}
activity:
  window: 24h
  max_items: 3
  repos: [gfx-labs/acphost]
`

type fakeActivity struct {
	mu    sync.Mutex
	gh    map[string][]rpc.ActivityItem
	calls map[string]int
	err   error
}

func (f *fakeActivity) GitHub(_ context.Context, repo string, st *activity.RepoPoll) ([]rpc.ActivityItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[repo]++
	if f.err != nil {
		return nil, f.err
	}
	st.EventsETag = "etag-" + repo
	return f.gh[repo], nil
}

func (f *fakeActivity) Linear(context.Context, string, time.Time) ([]rpc.ActivityItem, error) {
	return nil, nil
}

func newActivityHarness(t *testing.T) (*trackerHarness, *fakeActivity) {
	t.Helper()
	dir := t.TempDir()
	cfg, err := config.Parse([]byte(fmt.Sprintf(activityYAML, dir, dir)))
	require.NoError(t, err)
	h := newTrackerHarness(t, cfg)
	h.svc.Activity.Load()
	return h, &fakeActivity{gh: map[string][]rpc.ActivityItem{}, calls: map[string]int{}}
}

func ghItem(repo, id, kind, actor, ref string, at time.Time) rpc.ActivityItem {
	return rpc.ActivityItem{
		ID: "gh:" + repo + ":" + id, Source: rpc.ActivityGitHub, Repo: repo, Kind: kind,
		Actor: actor, Bot: strings.HasSuffix(actor, "[bot]"), At: at, Title: kind, Ref: ref,
	}
}

func listActivity(t *testing.T, h *trackerHarness, p rpc.ActivityListParams) rpc.ActivityListResult {
	t.Helper()
	v, err := h.svc.ActivityList(t.Context(), p)
	require.NoError(t, err)
	return v.(rpc.ActivityListResult)
}

func TestActivityRecord(t *testing.T) {
	t.Parallel()
	h, _ := newActivityHarness(t)
	_, err := h.svc.ActivityRecord("js-s1", rpc.ActivityRecordParams{
		Action: "merge", Repo: "o/n", Target: "o/n#12", Decision: domain.GuardDeny, ExitCode: 1, Command: "gh pr merge 12",
	})
	require.NoError(t, err)
	res := listActivity(t, h, rpc.ActivityListParams{Kind: "gh-merge"})
	require.Len(t, res.Items, 1)
	it := res.Items[0]
	assert.Equal(t, "js-s1", it.Actor)
	assert.Equal(t, "12", it.Ref)
	assert.Equal(t, "o/n", it.Repo)
	assert.Contains(t, it.Title, "deny")
	assert.Equal(t, "gh pr merge 12", it.Body)

	_, err = h.svc.ActivityRecord("js-s1", rpc.ActivityRecordParams{Action: "merge"})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

func TestActivityPollListAndLinks(t *testing.T) {
	t.Parallel()
	h, src := newActivityHarness(t)
	now := h.clk.Now()
	run := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindRun, Title: "run",
		Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":255}}`),
	})
	storetest.CreateTicket(t, h.st, store.NewTicket{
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

	assert.Equal(t, 3, h.svc.Activity.Poll(t.Context(), src))
	assert.Equal(t, 0, h.svc.Activity.Poll(t.Context(), src), "items are deduped by id")

	res := listActivity(t, h, rpc.ActivityListParams{})
	require.Len(t, res.Items, 3, "the 48h-old push is outside the 24h window")
	assert.Equal(t, []string{"github:gfx-labs/acphost", "github:gfx-labs/jobshop"}, res.Sources)
	assert.Equal(t, "ci", res.Items[0].Kind, "newest first")
	assert.Equal(t, []string{run.ID}, res.Items[1].Tickets, "issue links to its run")
	assert.Equal(t, []string{run.ID}, res.Items[2].Tickets, "a step's PR links to the step's run")
	assert.Len(t, listActivity(t, h, rpc.ActivityListParams{Ticket: run.ID}).Items, 2)

	_, err := h.svc.ActivityList(t.Context(), rpc.ActivityListParams{Bots: "robots"})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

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

func TestRevertLearning(t *testing.T) {
	t.Parallel()
	const revRepo = "gfx-labs/jobshop"
	h, fa := newActivityHarness(t)
	now := h.clk.Now()
	run := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"done"}`),
		Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":265}}`),
	})
	step := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindStep, Title: "implement", ParentID: run.ID,
		Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
	})
	_, err := store.AddComment(t.Context(), h.st, "s1", step.ID, "PR https://github.com/gfx-labs/jobshop/pull/268 head abc")
	require.NoError(t, err)

	src := &fakeReverts{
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
	h.activitySrc = src
	mergeItem := func(id string, n int, at time.Time) rpc.ActivityItem {
		return ghItem(revRepo, id, "merge", "elee1766", fmt.Sprint(n), at)
	}
	revertLearnings := func() []domain.Learning {
		t.Helper()
		ls, err := knowledge.ListLearnings(t.Context(), h.st, store.LearningFilter{Kind: domain.LearningCorrection})
		require.NoError(t, err)
		return ls
	}

	fa.gh[revRepo] = []rpc.ActivityItem{
		mergeItem("m270", 270, now.Add(-3*time.Minute)),
		mergeItem("m281", 281, now.Add(-2*time.Minute)),
	}
	h.svc.Activity.Poll(t.Context(), src)
	assert.Empty(t, revertLearnings(), "a non-revert and a revert of a non-jobshop PR record nothing")

	fa.gh[revRepo] = append(fa.gh[revRepo], mergeItem("m271", 271, now.Add(-time.Minute)))
	h.svc.Activity.Poll(t.Context(), src)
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
	require.NoError(t, os.Remove(filepath.Join(h.dir, activity.File)))
	h.rebuild()
	h.svc.Activity.Load()
	h.svc.Activity.Poll(t.Context(), src)
	assert.Len(t, revertLearnings(), 1, "a revert is recorded once")
}
