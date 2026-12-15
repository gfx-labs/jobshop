package ticketview_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketview"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func openView(t *testing.T) (*ticketview.View, store.Store, *clock.Fake) {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	v := &ticketview.View{Store: st, Config: func() *config.Config { return &config.Config{} }, Now: clk.Now, Log: testutil.DiscardLog()}
	return v, st, clk
}

func timelineOf(t *testing.T, v *ticketview.View, id string) rpc.TimelineResult {
	t.Helper()
	sc := ticketview.Scope{Admin: true, Current: func(_ context.Context, id string) (string, error) { return id, nil }}
	out, err := v.Timeline(t.Context(), sc, rpc.GraphParams{ID: id})
	require.NoError(t, err)
	return out.(rpc.TimelineResult)
}

func rowOf(t *testing.T, tl rpc.TimelineResult, id string) rpc.TimelineRow {
	t.Helper()
	for _, r := range tl.Rows {
		if r.ID == id {
			return r
		}
	}
	require.Failf(t, "no row", id)
	return rpc.TimelineRow{}
}

func segStates(r rpc.TimelineRow) []string {
	out := make([]string, len(r.Segments))
	for i, s := range r.Segments {
		out[i] = s.State
	}
	return out
}

func markerKinds(r rpc.TimelineRow) []string {
	out := make([]string, len(r.Markers))
	for i, m := range r.Markers {
		out[i] = m.Kind
	}
	return out
}

func TestTimelineSegments(t *testing.T) {
	t.Parallel()
	v, st, clk := openView(t)
	ctx := t.Context()
	t0 := clk.Now()
	s1, s2 := storetest.CreateSession(t, st, "dev"), storetest.CreateSession(t, st, "dev")
	run := storetest.CreateRun(t, st, "w", "", nil)
	a := storetest.CreateStep(t, st, run.ID, "implement", "dev", 0)
	b := storetest.CreateStep(t, st, run.ID, "review", "dev", 1)
	storetest.AddEdge(t, st, domain.Edge{From: b.ID, To: a.ID, Kind: domain.EdgeBlocks})

	clk.Advance(time.Minute)
	_, cl := storetest.Claim(t, st, a.ID, s1.ID)
	clk.Advance(2 * time.Minute)
	waitFields, err := json.Marshal(domain.StepFields{
		Run: run.ID, Step: "implement", Index: 0, Retries: 3,
		Wait: &domain.Wait{
			Conds:  []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Required: true}},
			Reason: "CI on PR 5", Since: clk.Now(),
		},
	})
	require.NoError(t, err)
	_, err = st.Update(ctx, s1.ID, a.ID, store.Update{Fields: waitFields})
	require.NoError(t, err)
	_, err = st.Release(ctx, "", a.ID, &cl, store.Outcome{Reason: "waiting: CI on PR 5", Until: clk.Now()})
	require.NoError(t, err)

	mid := rowOf(t, timelineOf(t, v, run.ID), a.ID)
	assert.Equal(t, []string{"queued", "working", "waiting"}, segStates(mid))
	assert.True(t, mid.Segments[2].End.IsZero())
	assert.Equal(t, "CI on PR 5", mid.Segments[2].Detail)
	require.Len(t, mid.Segments[2].Wait, 1)
	assert.Equal(t, "waiting", mid.Segments[2].Wait[0].State)
	assert.Contains(t, mid.Segments[2].Wait[0].URL, "acme/widget/pull/5")

	clk.Advance(5 * time.Minute)
	clearedFields, err := json.Marshal(domain.StepFields{Run: run.ID, Step: "implement", Index: 0, Retries: 3})
	require.NoError(t, err)
	_, err = st.Update(ctx, "controller", a.ID, store.Update{Fields: clearedFields})
	require.NoError(t, err)
	storetest.AddComment(t, st, "controller", a.ID, "Wait (CI on PR 5) ended: condition met: checks green")

	clk.Advance(time.Minute)
	_, cl = storetest.Claim(t, st, a.ID, s1.ID)
	clk.Advance(time.Minute)
	_, err = st.Release(ctx, "", a.ID, &cl, store.Outcome{Reason: "tests failed"})
	require.NoError(t, err)
	_, cl = storetest.Claim(t, st, a.ID, s2.ID)
	clk.Advance(2 * time.Minute)
	_, err = store.Close(ctx, st, "", a.ID, &cl, "done")
	require.NoError(t, err)

	tl := timelineOf(t, v, run.ID)
	row := rowOf(t, tl, a.ID)
	assert.Equal(t, []string{"queued", "working", "waiting", "queued", "retry", "working"}, segStates(row))
	assert.Equal(t, s1.ID, row.Segments[1].Actor)
	assert.Equal(t, "met", row.Segments[2].Ended)
	assert.Equal(t, "met", row.Segments[2].Wait[0].State)
	assert.Equal(t, "tests failed", row.Segments[4].Detail)
	assert.Equal(t, s1.ID, row.Segments[4].Actor)
	assert.Equal(t, s2.ID, row.Segments[5].Actor)
	assert.Equal(t, row.CreatedAt, row.Segments[0].Start)
	assert.WithinDuration(t, t0, row.CreatedAt, time.Millisecond)
	for i := 1; i < len(row.Segments); i++ {
		assert.Equal(t, row.Segments[i-1].End, row.Segments[i].Start, "segment %d follows the one before", i)
	}
	assert.Equal(t, row.ClosedAt, row.Segments[len(row.Segments)-1].End)
	assert.False(t, row.Partial)
	assert.Equal(t, row.Segments[1].Start, row.Started)
	assert.Contains(t, markerKinds(row), rpc.MarkerSession)

	assert.Equal(t, run.ID, tl.Rows[0].ID)
	assert.Equal(t, 0, tl.Rows[0].Depth)
	assert.Equal(t, 1, row.Depth)
	assert.Equal(t, run.ID, row.Parent)
	assert.Equal(t, []string{"working"}, segStates(tl.Rows[0]))
	assert.Contains(t, tl.Arrows, rpc.TimelineArrow{From: a.ID, To: b.ID, Kind: "blocks", State: rpc.ArrowMet})
	assert.Equal(t, []string{"queued"}, segStates(rowOf(t, tl, b.ID)))
}

func TestTimelineHumanAndConflict(t *testing.T) {
	t.Parallel()
	v, st, clk := openView(t)
	ctx := t.Context()
	s1 := storetest.CreateSession(t, st, "dev")
	q := storetest.CreateTicket(t, st, store.NewTicket{Title: "q", Pool: "dev", Labels: []string{triggers.NeedsHumanLabel, attention.QuestionLabel}})
	clk.Advance(time.Minute)
	require.NoError(t, store.RemoveLabel(ctx, st, "admin", q.ID, attention.QuestionLabel))
	clk.Advance(time.Minute)
	require.NoError(t, store.RemoveLabel(ctx, st, "admin", q.ID, triggers.NeedsHumanLabel))
	clk.Advance(time.Minute)

	blocker := storetest.CreateTicket(t, st, store.NewTicket{Title: "blocker", Pool: "dev"})
	blocked := storetest.CreateTicket(t, st, store.NewTicket{Title: "blocked", Pool: "dev"})
	clk.Advance(time.Minute)
	storetest.Claim(t, st, blocked.ID, s1.ID)
	storetest.AddEdge(t, st, domain.Edge{From: blocked.ID, To: blocker.ID, Kind: domain.EdgeBlocks})
	storetest.AddEdge(t, st, domain.Edge{From: q.ID, To: blocker.ID, Kind: domain.EdgeWaitsFor})

	tl := timelineOf(t, v, blocked.ID)
	assert.Contains(t, tl.Arrows, rpc.TimelineArrow{From: blocker.ID, To: blocked.ID, Kind: "blocks", State: rpc.ArrowConflict})
	assert.Contains(t, tl.Arrows, rpc.TimelineArrow{From: blocker.ID, To: q.ID, Kind: "waits_for", State: rpc.ArrowBlocking})
	row := rowOf(t, tl, q.ID)
	assert.Equal(t, []string{"human", "queued"}, segStates(row))
	assert.Equal(t, triggers.NeedsHumanLabel, row.Segments[0].Detail)
	assert.WithinDuration(t, row.CreatedAt.Add(2*time.Minute), row.Segments[1].Start, time.Millisecond)
	assert.Equal(t, []string{"queued", "working"}, segStates(rowOf(t, tl, blocked.ID)))
}

func TestTimelineDeferral(t *testing.T) {
	t.Parallel()
	v, st, clk := openView(t)
	s1 := storetest.CreateSession(t, st, "dev")
	task := storetest.CreateTicket(t, st, store.NewTicket{Title: "later", Pool: "dev"})
	_, cl := storetest.Claim(t, st, task.ID, s1.ID)
	clk.Advance(time.Minute)
	until := clk.Now().Add(10 * time.Minute)
	_, err := st.Release(t.Context(), "", task.ID, &cl, store.Outcome{Reason: "not yet", Until: until})
	require.NoError(t, err)
	clk.Advance(30 * time.Minute)

	row := rowOf(t, timelineOf(t, v, task.ID), task.ID)
	assert.Equal(t, []string{"working", "deferred", "queued"}, segStates(row))
	assert.Equal(t, until, row.Segments[1].End)
	assert.Equal(t, until, row.Segments[1].Until)
	assert.True(t, row.Segments[2].End.IsZero())
	assert.NotContains(t, segStates(row), "retry")
}

func TestTimelinePartial(t *testing.T) {
	t.Parallel()
	now := storetest.DefaultTime
	tk := domain.Ticket{ID: "js-e", Kind: domain.KindTask, Status: domain.StatusOpen, CreatedAt: now.Add(-time.Hour)}
	row := ticketview.TimelineRow(&config.Config{}, tk, store.Thread{}, now, nil)
	assert.True(t, row.Partial)
	assert.Equal(t, []string{"unknown", "queued"}, segStates(row))
	assert.Equal(t, now, row.Segments[0].End)
}

func TestTimelineMarkers(t *testing.T) {
	t.Parallel()
	v, st, clk := openView(t)
	ctx := t.Context()
	s1 := storetest.CreateSession(t, st, "dev")
	tk := storetest.CreateTicket(t, st, store.NewTicket{Title: "t", Pool: "dev"})
	other := storetest.CreateTicket(t, st, store.NewTicket{Title: "o", Pool: "dev"})
	clk.Advance(time.Minute)
	cm := storetest.AddComment(t, st, "alice", tk.ID, "first line\nsecond line")
	clk.Advance(time.Minute)
	require.NoError(t, store.AddLabel(ctx, st, "admin", tk.ID, "blocked-upstream"))
	clk.Advance(time.Minute)
	storetest.Claim(t, st, tk.ID, s1.ID)
	clk.Advance(time.Minute)
	storetest.AddEdge(t, st, domain.Edge{From: tk.ID, To: other.ID, Kind: domain.EdgeWaitsFor})
	clk.Advance(time.Minute)
	title := "renamed"
	_, err := st.Update(ctx, "admin", tk.ID, store.Update{Title: &title})
	require.NoError(t, err)

	row := rowOf(t, timelineOf(t, v, tk.ID), tk.ID)
	var labels []string
	for _, m := range row.Markers {
		labels = append(labels, m.Kind+": "+m.Label)
		switch m.Kind {
		case rpc.MarkerComment:
			assert.Equal(t, cm.ID, m.Comment)
			assert.Equal(t, "alice", m.Actor)
		case rpc.MarkerEvent:
			assert.NotZero(t, m.Seq)
		}
	}
	assert.Equal(t, []string{
		"comment: first line",
		"event: label added: blocked-upstream",
		"event: relationship added: waits_for " + other.ID,
		"event: updated: title",
	}, labels)
	assert.True(t, slices.IsSortedFunc(row.Markers, func(a, b rpc.TimelineMarker) int { return a.At.Compare(b.At) }))
}

var turnBase = time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)

func tm(mins int) time.Time { return turnBase.Add(time.Duration(mins) * time.Minute) }

type hist []store.HistoryEntry

func (h hist) add(mins int, actor, op string, diff any) hist {
	d, _ := json.Marshal(diff)
	return append(h, store.HistoryEntry{Seq: int64(len(h) + 1), At: tm(mins), Actor: actor, Op: op, Diff: d})
}

func (h hist) turnEnd(mins int, actor, stop string) hist {
	return h.add(mins, actor, domain.OpTurnEnd, domain.TurnDiff{Stop: stop})
}

func turnRow(h hist, closedAt, now int, busy bool) rpc.TimelineRow {
	tk := domain.Ticket{ID: "js-t", Kind: domain.KindTask, Status: domain.StatusOpen, CreatedAt: tm(0)}
	if closedAt > 0 {
		tk.Status, tk.ClosedAt = domain.StatusClosed, tm(closedAt)
	}
	full := append(hist{}.add(0, "admin", "create", map[string]any{}), h...)
	for i := range full {
		full[i].Seq = int64(i + 1)
	}
	return ticketview.TimelineRow(&config.Config{}, tk, store.Thread{History: full}, tm(now), func(string) bool { return busy })
}

func workingSeg(t *testing.T, r rpc.TimelineRow) rpc.TimelineSegment {
	t.Helper()
	for _, s := range r.Segments {
		if s.State == rpc.TimelineWorking || s.State == rpc.TimelineRetry {
			return s
		}
	}
	require.Fail(t, "no working segment", "%v", segStates(r))
	return rpc.TimelineSegment{}
}

func TestTimelineTurns(t *testing.T) {
	t.Parallel()
	t.Run("pairs", func(t *testing.T) {
		h := hist{}.add(1, "s1", "claim", nil).
			add(2, "s1", domain.OpTurnStart, nil).turnEnd(5, "s1", "end_turn").
			add(10, "s1", domain.OpTurnStart, nil).turnEnd(12, "s1", "cancelled").
			add(13, "s1", "close", map[string]any{"resolution": "done"})
		s := workingSeg(t, turnRow(h, 13, 20, false))
		assert.Equal(t, []rpc.TimelineTurn{{Start: tm(2), End: tm(5), Stop: "end_turn"}, {Start: tm(10), End: tm(12), Stop: "cancelled"}}, s.Turns)
	})
	t.Run("none", func(t *testing.T) {
		h := hist{}.add(1, "s1", "claim", nil).add(9, "s1", "close", map[string]any{"resolution": "done"})
		assert.Nil(t, workingSeg(t, turnRow(h, 9, 20, false)).Turns)
	})
	t.Run("cut by close", func(t *testing.T) {
		h := hist{}.add(1, "s1", "claim", nil).
			add(2, "s1", domain.OpTurnStart, nil).
			add(6, "s1", "close", map[string]any{"resolution": "done"}).
			turnEnd(8, "s1", "end_turn")
		s := workingSeg(t, turnRow(h, 6, 20, false))
		assert.Equal(t, []rpc.TimelineTurn{{Start: tm(2), End: tm(6), Stop: "end_turn"}}, s.Turns)
		assert.Equal(t, tm(6), s.End)
	})
	t.Run("missing end", func(t *testing.T) {
		h := hist{}.add(1, "s1", "claim", nil).add(2, "s1", domain.OpTurnStart, nil).add(7, "s1", domain.OpTurnStart, nil)
		s := workingSeg(t, turnRow(h, 0, 20, true))
		assert.Equal(t, []rpc.TimelineTurn{{Start: tm(2), End: tm(7)}, {Start: tm(7)}}, s.Turns)
		assert.Equal(t, tm(20), workingSeg(t, turnRow(h, 0, 20, false)).Turns[1].End)
		h2 := append(hist{}, h...).add(15, "s1", "close", map[string]any{"resolution": "done"})
		assert.Equal(t, tm(15), workingSeg(t, turnRow(h2, 15, 20, true)).Turns[1].End)
	})
	t.Run("outside claim", func(t *testing.T) {
		h := hist{}.
			add(1, "s1", domain.OpTurnStart, nil).turnEnd(2, "s1", "end_turn").
			add(3, "s1", "claim", nil).
			add(4, "s1", domain.OpTurnStart, nil).turnEnd(5, "s1", "end_turn").
			add(6, "s1", "release", map[string]any{"reason": "later"}).
			add(7, "s1", domain.OpTurnStart, nil).turnEnd(8, "s1", "end_turn").
			add(9, "s2", "claim", nil).
			add(10, "s1", domain.OpTurnStart, nil).turnEnd(11, "s1", "end_turn").
			add(12, "s2", domain.OpTurnStart, nil).turnEnd(13, "s2", "end_turn").
			add(14, "s2", "close", map[string]any{"resolution": "done"})
		var work []rpc.TimelineSegment
		for _, s := range turnRow(h, 14, 20, false).Segments {
			if s.State == rpc.TimelineWorking {
				work = append(work, s)
			}
		}
		require.Len(t, work, 2)
		assert.Equal(t, []rpc.TimelineTurn{{Start: tm(4), End: tm(5), Stop: "end_turn"}}, work[0].Turns)
		assert.Equal(t, []rpc.TimelineTurn{{Start: tm(12), End: tm(13), Stop: "end_turn"}}, work[1].Turns)
	})
	t.Run("retry", func(t *testing.T) {
		h := hist{}.add(1, "s1", "claim", nil).
			add(2, "s1", domain.OpTurnStart, nil).turnEnd(4, "s1", "error").
			add(5, "s1", "release", map[string]any{"reason": "tests failed", "failures": 1})
		s := workingSeg(t, turnRow(h, 0, 20, false))
		assert.Equal(t, rpc.TimelineRetry, s.State)
		assert.Equal(t, []rpc.TimelineTurn{{Start: tm(2), End: tm(4), Stop: "error"}}, s.Turns)
	})
}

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

// TestRunLinksPRUnavailable (#1294): a step whose comments cannot be read, or
// a run with no step to read, is "unavailable" when no PR is found, not "none".
func TestRunLinksPRUnavailable(t *testing.T) {
	t.Parallel()
	v, st, _ := openView(t)
	ctx := t.Context()
	run := storetest.CreateRun(t, st, "pr", domain.RunRunning, nil)
	good := storetest.CreateTicket(t, st, store.NewTicket{Title: "good", Pool: "dev"})
	bad := storetest.CreateTicket(t, st, store.NewTicket{Title: "bad", Pool: "dev"})
	fail := &failThread{Store: st, bad: map[string]bool{}}
	v.Store = fail

	_, state, err := v.RunLinks(ctx, run, []domain.Ticket{good})
	require.NoError(t, err)
	assert.Equal(t, rpc.PRNone, state, "read fine, no PR")

	_, state, err = v.RunLinks(ctx, run, nil)
	require.NoError(t, err)
	assert.Equal(t, rpc.PRUnavailable, state, "no step to read")

	fail.bad[bad.ID] = true
	links, state, err := v.RunLinks(ctx, run, []domain.Ticket{good, bad})
	require.NoError(t, err, "a read error does not fail run.show")
	assert.Empty(t, links)
	assert.Equal(t, rpc.PRUnavailable, state)

	storetest.AddComment(t, st, "controller", good.ID, "PR https://github.com/acme/widget/pull/7 head abc")
	links, state, err = v.RunLinks(ctx, run, []domain.Ticket{good, bad})
	require.NoError(t, err)
	assert.Equal(t, []string{"https://github.com/acme/widget/pull/7"}, links)
	assert.Equal(t, rpc.PRLinked, state, "a PR found is linked whatever failed")

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = v.RunLinks(cancelled, run, []domain.Ticket{bad})
	assert.Error(t, err, "a cancelled caller is an error")
}
