package control

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// statusYAML is scanYAML where the plan pool may read attention.
var statusYAML = strings.Replace(scanYAML, "  plan: {agent: fake, dir: %[1]q}", "  plan: {agent: fake, dir: %[1]q, admin: [attention]}", 1)

// callCounter counts every store read the summary can make.
type callCounter struct {
	store.Store
	n atomic.Int64
}

func (s *callCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	s.n.Add(1)
	return s.Store.List(ctx, f)
}

func (s *callCounter) Get(ctx context.Context, id string) (domain.Ticket, error) {
	s.n.Add(1)
	return s.Store.Get(ctx, id)
}

func (s *callCounter) CommentsFor(ctx context.Context, ids []string) (map[string][]domain.Comment, error) {
	s.n.Add(1)
	return s.Store.CommentsFor(ctx, ids)
}

func (s *callCounter) Thread(ctx context.Context, id string, p store.Parts) (store.Thread, error) {
	s.n.Add(1)
	return s.Store.Thread(ctx, id, p)
}

// startStatusRun starts a run of workflow work for issue n and, with
// merged, records that its first step's wait on PR n ended by a merge, as
// the wait engine does.
func startStatusRun(t *testing.T, c *Controller, n string, merged bool) rpc.RunResult {
	t.Helper()
	ctx := t.Context()
	res, err := c.runStart(ctx, scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "work", Vars: map[string]string{"n": n}, Key: "issue-" + n, Force: true})
	require.NoError(t, err)
	run := res.(rpc.RunResult)
	if !merged {
		return run
	}
	step := run.Steps[0]
	pr := 0
	for _, r := range n {
		pr = pr*10 + int(r-'0')
	}
	w := &domain.Wait{
		Conds:  []domain.WaitCond{{Type: domain.WaitPR, Repo: "acme/widget", PR: pr, State: "merged"}},
		Reason: "merge of PR " + n, Since: c.now(),
	}
	step, err = c.writeWait(ctx, "admin", step, w, store.Update{})
	require.NoError(t, err)
	_, err = c.clearWait(ctx, step, w, "condition met: acme/widget#"+n+" merged")
	require.NoError(t, err)
	return run
}

func statusOf(t *testing.T, c *Controller, sc scope) rpc.StatusSummary {
	t.Helper()
	res, err := c.statusSummary(t.Context(), sc, struct{}{})
	require.NoError(t, err)
	return res.(rpc.StatusSummary)
}

func TestStatusSummary(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanControllerYAML(t, statusYAML)
	admin := scope{admin: true, actor: "admin"}

	empty := statusOf(t, c, admin)
	assert.False(t, empty.Targets.Available)
	assert.NotEmpty(t, empty.Targets.Reason)
	assert.Empty(t, empty.InFlight.Workflows)
	assert.Empty(t, empty.Merged.PRs)
	assert.Empty(t, empty.Decisions.Items)

	merged := startStatusRun(t, c, "7", true)
	plain := startStatusRun(t, c, "8", false)
	clk.advance(time.Hour)
	blocked := mkTicket(t, c, store.NewTicket{Title: "stuck", Labels: []string{blockedLabel}})
	q := mkTicket(t, c, store.NewTicket{Title: "which way", Labels: []string{needsHumanLabel}})
	clk.advance(time.Hour)

	got := statusOf(t, c, admin)
	require.Len(t, got.InFlight.Workflows, 1)
	assert.Equal(t, "work", got.InFlight.Workflows[0].Workflow)
	require.Len(t, got.InFlight.Workflows[0].Runs, 2)
	assert.Equal(t, merged.Run.ID, got.InFlight.Workflows[0].Runs[0].ID)
	assert.Equal(t, "issue-7", got.InFlight.Workflows[0].Runs[0].Key)
	assert.Equal(t, plain.Run.ID, got.InFlight.Workflows[0].Runs[1].ID)

	require.Len(t, got.Merged.PRs, 1)
	pr := got.Merged.PRs[0]
	assert.Equal(t, "acme/widget", pr.Repo)
	assert.Equal(t, 7, pr.Number)
	assert.Equal(t, merged.Run.ID, pr.Run)
	assert.Equal(t, "acme/widget#7", pr.Ref)
	assert.Equal(t, "issue-7", pr.Key)
	assert.Empty(t, got.CompletedRuns.Runs, "open runs are not completed")

	require.Len(t, got.Blocked.Items, 1)
	assert.Equal(t, blocked.ID, got.Blocked.Items[0].ID)
	require.Len(t, got.Decisions.Items, 1)
	assert.Equal(t, q.ID, got.Decisions.Items[0].Item.ID)
	assert.InDelta(t, time.Hour.Seconds(), got.Decisions.Items[0].AgeSeconds, 1)
}

// TestStatusSummaryGrant: the summary lists decisions across projects, so it
// needs the attention grant (or the admin socket).
func TestStatusSummaryGrant(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, statusYAML)
	_, err := c.statusSummary(t.Context(), scope{pool: "dev", project: "js", actor: "s"}, struct{}{})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	_, err = c.statusSummary(t.Context(), scope{pool: "plan", project: "js", actor: "s"}, struct{}{})
	require.NoError(t, err)
	_, err = c.statusSummary(t.Context(), scope{admin: true}, struct{}{})
	require.NoError(t, err)
}

// statusCalls is how many store calls one summary makes over n runs, every
// one with a merged PR.
func statusCalls(t *testing.T, n int) int64 {
	t.Helper()
	c, _, _ := scanControllerYAML(t, statusYAML)
	for i := range n {
		startStatusRun(t, c, string(rune('1'+i)), true)
	}
	counter := &callCounter{Store: c.store}
	c.store = counter
	got := statusOf(t, c, scope{admin: true})
	require.Len(t, got.Merged.PRs, n)
	return counter.n.Load()
}

func TestStatusSummaryQueriesDoNotGrowWithRuns(t *testing.T) {
	t.Parallel()
	few, many := statusCalls(t, 1), statusCalls(t, 8)
	assert.Equal(t, few, many, "store calls for 1 run vs 8")
	assert.Positive(t, few)
}
