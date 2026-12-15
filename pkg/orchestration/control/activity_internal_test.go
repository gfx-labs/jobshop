package control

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

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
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

func activityController(t *testing.T) (*Controller, *scanClock, *fakeActivity) {
	t.Helper()
	c, clk, _ := subController(t)
	setConfig(t, c, fmt.Sprintf(activityYAML, c.root.Dir, c.root.Dir))
	c.activitySvc().Load()
	return c, clk, &fakeActivity{gh: map[string][]rpc.ActivityItem{}, calls: map[string]int{}}
}

func ghItem(repo, id, kind, actor, ref string, at time.Time) rpc.ActivityItem {
	return rpc.ActivityItem{ID: "gh:" + repo + ":" + id, Source: rpc.ActivityGitHub, Repo: repo, Kind: kind, Actor: actor, Bot: strings.HasSuffix(actor, "[bot]"), At: at, Title: kind, Ref: ref}
}

func listActivity(t *testing.T, c *Controller, p rpc.ActivityListParams) rpc.ActivityListResult {
	t.Helper()
	v, err := c.activityList(t.Context(), scope{admin: true}, p)
	require.NoError(t, err)
	return v.(rpc.ActivityListResult)
}

// TestActivityPollListAndLinks: the controller feeds polled items through
// the inbox and admission into the feed, and listing links them to runs
// and tickets from meta at list time.
func TestActivityPollListAndLinks(t *testing.T) {
	t.Parallel()
	c, clk, src := activityController(t)
	now := clk.now()
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`), Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":255}}`)})
	mkTicket(t, c, store.NewTicket{Kind: domain.KindStep, Title: "step", Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`), ParentID: run.ID, Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","pr":"260"}}`)})
	src.gh["gfx-labs/jobshop"] = []rpc.ActivityItem{
		ghItem("gfx-labs/jobshop", "1", "comment", "elee1766", "255", now.Add(-time.Hour)),
		ghItem("gfx-labs/jobshop", "2", "review", "elee-agent[bot]", "260", now.Add(-2*time.Hour)),
		ghItem("gfx-labs/jobshop", "old", "push", "elee1766", "", now.Add(-48*time.Hour)),
	}
	src.gh["gfx-labs/acphost"] = []rpc.ActivityItem{ghItem("gfx-labs/acphost", "3", "ci", "elee1766", "", now.Add(-30*time.Minute))}

	assert.Equal(t, 3, c.pollActivity(t, src))
	assert.Equal(t, 0, c.pollActivity(t, src), "items are deduped by id")

	res := listActivity(t, c, rpc.ActivityListParams{})
	require.Len(t, res.Items, 3, "the 48h-old push is outside the 24h window")
	assert.Equal(t, []string{"github:gfx-labs/acphost", "github:gfx-labs/jobshop"}, res.Sources)
	assert.Equal(t, "ci", res.Items[0].Kind, "newest first")
	assert.Equal(t, []string{run.ID}, res.Items[1].Tickets, "issue links to its run")
	assert.Equal(t, []string{run.ID}, res.Items[2].Tickets, "a step's PR links to the step's run")
	assert.Len(t, listActivity(t, c, rpc.ActivityListParams{Ticket: run.ID}).Items, 2)
}

func TestActivityGrantAndOff(t *testing.T) {
	t.Parallel()
	c, _, _ := activityController(t)
	_, err := c.activityList(t.Context(), scope{pool: "dev"}, rpc.ActivityListParams{})
	require.ErrorContains(t, err, "activity")
	_, err = c.activityList(t.Context(), scope{pool: "plan"}, rpc.ActivityListParams{})
	require.NoError(t, err)
	_, err = c.activityList(t.Context(), scope{admin: true}, rpc.ActivityListParams{Bots: "robots"})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

// pollActivity runs one poll pass on src.
func (c *Controller) pollActivity(t *testing.T, src activity.Source) int {
	t.Helper()
	return c.activitySvc().Poll(t.Context(), src)
}

// forgetActivity drops the feed cache file and the loaded service, as a
// lost cache directory would.
func (c *Controller) forgetActivity(t *testing.T) {
	t.Helper()
	require.NoError(t, os.Remove(filepath.Join(c.root.Dir, activity.File)))
	c.services.tracker = lazy[tracker.Service]{}
}

// A GitHub token shape the default gitleaks rules detect, split so the
// literal is not a token in this file.
const fakeGHToken = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"

// TestRedactOnWrite (#574): comments, reports and learnings holding a
// token are stored masked.
func TestRedactOnWrite(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "r1")

	_, err := c.comment(ctx, sc, rpc.CommentParams{Body: "token " + fakeGHToken})
	require.NoError(t, err)
	cms := mustComments(t, c, step.ID)
	last := cms[len(cms)-1].Body
	assert.NotContains(t, last, fakeGHToken)
	assert.Contains(t, last, redact.Mask)

	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportProgress, Note: "used " + fakeGHToken})
	require.NoError(t, err)
	got := mustGet(t, c, step.ID)
	assert.NotContains(t, string(got.Meta), fakeGHToken)

	out, err := c.learnAdd(ctx, sc, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "set " + fakeGHToken, Fix: "unset " + fakeGHToken})
	require.NoError(t, err)
	l := out.(domain.Learning)
	assert.NotContains(t, l.Summary+l.Fix, fakeGHToken)
	ls := learnings(t, c, store.LearningFilter{})
	for _, x := range ls {
		assert.NotContains(t, x.Summary+x.Fix, fakeGHToken)
	}
}

// TestRedactActivity: a masked write is recorded as redacted, without the
// secret.
func TestRedactActivity(t *testing.T) {
	t.Parallel()
	c, _, _ := activityController(t)
	c.redactWrite(scope{session: "js-s1"}, "comment on", "js-1", new("plain"))
	assert.Empty(t, listActivity(t, c, rpc.ActivityListParams{Kind: "redact"}).Items, "clean text records nothing")
	s := "x " + fakeGHToken
	c.redactWrite(scope{session: "js-s1"}, "comment on", "js-1", &s)
	res := listActivity(t, c, rpc.ActivityListParams{Kind: "redact"})
	require.Len(t, res.Items, 1)
	assert.True(t, res.Items[0].Redacted)
	b, _ := json.Marshal(res.Items[0])
	assert.NotContains(t, string(b), fakeGHToken)
}
