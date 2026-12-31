package ticketview_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestGraphTimeline (JOB-240): ticket.graph returns the timeline of its own
// walk when asked, the same one ticket.timeline builds.
func TestGraphTimeline(t *testing.T) {
	t.Parallel()
	v, st, _ := openView(t)
	run := storetest.CreateRun(t, st, "w", "", nil)
	storetest.CreateStep(t, st, run.ID, "implement", "dev", 0)

	plain := graphOf(t, v, run.ID)
	assert.Nil(t, plain.Timeline)

	out, err := v.Graph(t.Context(), rpc.Whoami{Admin: true}, rpc.GraphParams{ID: run.ID, Timeline: true})
	require.NoError(t, err)
	g := out.(rpc.GraphResult)
	require.NotNil(t, g.Timeline)
	assert.Equal(t, timelineOf(t, v, run.ID), *g.Timeline)
}

// TestTraceSystemCreators (JOB-240): a ticket made by a Desk user, an admin
// or the controller is not a child of whatever that actor claimed, while a
// session's ticket made inside its hold still is.
func TestTraceSystemCreators(t *testing.T) {
	t.Parallel()
	v, st, clk := openView(t)
	ctx := t.Context()
	parent := storetest.CreateTicket(t, st, store.NewTicket{Title: "parent"})
	session := storetest.CreateSession(t, st, "dev")
	clk.Advance(time.Minute)
	for _, actor := range []string{"controller", "desk:alice", session.ID} {
		_, cl, err := st.Claim(ctx, parent.ID, actor, time.Hour)
		require.NoError(t, err)
		clk.Advance(time.Minute)
		_, err = store.Create(ctx, st, actor, store.NewTicket{Project: parent.Project, Kind: domain.KindTask, Title: "by " + actor})
		require.NoError(t, err)
		clk.Advance(time.Minute)
		_, err = st.Release(ctx, actor, parent.ID, &cl, store.Outcome{Reason: "done"})
		require.NoError(t, err)
	}

	out, err := v.Trace(ctx, rpc.Whoami{Admin: true}, rpc.TraceParams{ID: parent.ID})
	require.NoError(t, err)
	var titles []string
	for _, c := range out.(rpc.TraceNode).Children {
		titles = append(titles, c.Title)
	}
	assert.Equal(t, []string{"by " + session.ID}, titles)
}

// TestTraceGitHubReference (JOB-240): "repo#n" finds the ticket whose
// meta.github.pr or issue is n, and a ticket that only names the reference
// in its text while none records the number.
func TestTraceGitHubReference(t *testing.T) {
	t.Parallel()
	v, st, _ := openView(t)
	ctx := t.Context()
	byPR := storetest.CreateTicket(t, st, store.NewTicket{Title: "pr", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","pr":42}}`)})
	byIssue := storetest.CreateTicket(t, st, store.NewTicket{Title: "issue", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`)})
	storetest.CreateTicket(t, st, store.NewTicket{Title: "other repo", Meta: json.RawMessage(`{"github":{"repo":"acme/other","issue":42}}`)})
	byText := storetest.CreateTicket(t, st, store.NewTicket{Title: "mentions", Body: "see acme/widget#99 for details"})

	for ref, want := range map[string]string{
		"acme/widget#42": byPR.ID, "widget#42": byPR.ID, "acme/widget#7": byIssue.ID, "acme/widget#99": byText.ID,
	} {
		out, err := v.Trace(ctx, rpc.Whoami{Admin: true}, rpc.TraceParams{ID: ref, Depth: 1})
		require.NoError(t, err, ref)
		assert.Equal(t, want, out.(rpc.TraceNode).ID, ref)
	}
	_, err := v.Trace(ctx, rpc.Whoami{Admin: true}, rpc.TraceParams{ID: "acme/widget#5", Depth: 1})
	require.ErrorIs(t, err, domain.ErrNotFound)
}
