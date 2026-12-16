package ticketview_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketview"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func graphOf(t *testing.T, v *ticketview.View, id string) rpc.GraphResult {
	t.Helper()
	sc := ticketview.Scope{Admin: true, Current: func(_ context.Context, id string) (string, error) { return id, nil }}
	out, err := v.Graph(t.Context(), sc, rpc.GraphParams{ID: id})
	require.NoError(t, err)
	return out.(rpc.GraphResult)
}

func waitRelations(g rpc.GraphResult) []rpc.GraphRelation {
	var out []rpc.GraphRelation
	for _, r := range g.Relations {
		if r.Kind == "wait" {
			out = append(out, r)
		}
	}
	return out
}

func setTaskWait(t *testing.T, st store.Store, id string, w *domain.Wait, comment string) {
	t.Helper()
	fields, err := json.Marshal(domain.TaskFields{Wait: w})
	require.NoError(t, err)
	_, err = st.Update(t.Context(), "controller", id, store.Update{Fields: fields, Comment: comment})
	require.NoError(t, err)
}

// TestGraphWaitEdges (#1091): a parked ticket has a wait edge to its
// target. A run wait points at the run's node, an external wait at an
// external node with its canonical URL. The edge says live or why it
// ended, and survives the wait being gone.
func TestGraphWaitEdges(t *testing.T) {
	t.Parallel()
	v, st, clk := openView(t)
	run := storetest.CreateRun(t, st, "w", domain.RunRunning, nil)
	a := storetest.CreateTicket(t, st, store.NewTicket{Title: "a", Pool: "dev"})

	setTaskWait(t, st, a.ID, &domain.Wait{
		Reason: "CI and run", Mode: domain.WaitAny, Since: clk.Now().UTC(),
		Conds: []domain.WaitCond{
			{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Workflow: "ci"},
			{Type: domain.WaitRun, Run: run.ID, State: "done"},
			{Type: domain.WaitLinearState, Thread: "JOB-150", State: "completed"},
			{Type: domain.WaitTime, At: clk.Now().Add(time.Minute)},
		},
	}, "")

	g := graphOf(t, v, a.ID)
	got := map[string]rpc.GraphRelation{}
	for _, r := range waitRelations(g) {
		got[r.To] = r
	}
	require.Len(t, got, 3, "a time condition has nothing to point at")
	runRel := got[run.ID]
	assert.Equal(t, rpc.GraphRelation{From: a.ID, To: run.ID, Kind: "wait", Type: domain.WaitRun, Reason: "CI and run", State: "waiting", Since: runRel.Since}, runRel)
	assert.False(t, runRel.Since.IsZero())
	ext := map[string]rpc.GraphExternal{}
	for _, e := range g.External {
		ext[e.ID] = e
	}
	checks := ext["ext:github.checks:acme/widget PR #5 checks: success (ci)"]
	assert.Equal(t, "https://github.com/acme/widget/pull/5", checks.URL)
	assert.Equal(t, runRel.Since, checks.At)
	linear := ext["ext:linear.state:Linear JOB-150: completed"]
	assert.Equal(t, "Linear JOB-150: completed", linear.Label)
	assert.Empty(t, linear.URL, "no configured workspace covers JOB")
	var nodes []string
	for _, n := range g.Nodes {
		nodes = append(nodes, n.ID)
	}
	assert.ElementsMatch(t, []string{a.ID, run.ID}, nodes, "the run is a node, externals are not")

	// A hand clear leaves the edges, marked cleared.
	clk.Advance(time.Minute)
	setTaskWait(t, st, a.ID, nil, "Wait (CI and run) ended: cleared by admin: not needed")
	assert.Nil(t, domain.WaitOf(storetest.Get(t, st, a.ID)))
	for _, r := range waitRelations(graphOf(t, v, a.ID)) {
		assert.Equal(t, "cleared", r.State, r.To)
	}

	// A new wait on the same target replaces the cleared edge. The head
	// moving invalidates it.
	clk.Advance(time.Minute)
	setTaskWait(t, st, a.ID, &domain.Wait{
		Reason: "approval", Since: clk.Now().UTC(),
		Conds: []domain.WaitCond{{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob", Head: "aaaa1111bbbb"}},
	}, "")
	clk.Advance(time.Minute)
	setTaskWait(t, st, a.ID, nil, "Wait (approval) ended: invalidated: acme/widget#5 head moved aaaa111 -> cccc222")
	require.Nil(t, domain.WaitOf(storetest.Get(t, st, a.ID)))
	states := map[string]string{}
	for _, r := range waitRelations(graphOf(t, v, a.ID)) {
		states[r.Type+" "+r.Reason] = r.State
	}
	assert.Equal(t, "invalidated", states["github.review approval"])
	assert.Equal(t, "cleared", states["run CI and run"])

	// A wait that is met says so.
	b := storetest.CreateTicket(t, st, store.NewTicket{Title: "b", Pool: "dev"})
	setTaskWait(t, st, b.ID, &domain.Wait{
		Reason: "merge", Since: clk.Now().UTC(),
		Conds: []domain.WaitCond{{Type: domain.WaitPR, Repo: "acme/widget", PR: 5, State: "merged"}},
	}, "")
	assert.Equal(t, "waiting", waitRelations(graphOf(t, v, b.ID))[0].State)
	clk.Advance(time.Minute)
	setTaskWait(t, st, b.ID, nil, "Wait (merge) ended: condition met: acme/widget#5 merged")
	require.Nil(t, domain.WaitOf(storetest.Get(t, st, b.ID)))
	rels := waitRelations(graphOf(t, v, b.ID))
	require.Len(t, rels, 1)
	assert.Equal(t, "met", rels[0].State)
}
