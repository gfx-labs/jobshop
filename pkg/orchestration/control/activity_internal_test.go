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

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	require.NoError(t, os.WriteFile(filepath.Join(c.root.Dir, config.FileName), fmt.Appendf(nil, activityYAML, c.root.Dir, c.root.Dir), 0o600))
	cfg, err := config.Load(c.root)
	require.NoError(t, err)
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	c.live.Store(lc)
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
	c.activity = activity.New(activityHost{c}, c.log, c.root.Dir)
}

// A full subscriber buffer marks it lagged and drops it; publish (the
// pump, so every write's wake-up) never waits on it, and other
// subscribers still get every event.
func TestHubLaggedDoesNotBlock(t *testing.T) {
	t.Parallel()
	h := newHub(2)
	slow, _ := h.add()
	fast, _ := h.add()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := int64(1); i <= 5; i++ {
			h.publish([]rpc.Event{{Seq: i}})
			<-fast.ch // fast keeps up
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("publish blocked on a slow subscriber")
	}
	select {
	case <-slow.lagged:
	default:
		t.Fatal("slow subscriber not marked lagged")
	}
	assert.Len(t, slow.ch, 2, "events before the overflow stay queued")
	assert.Equal(t, int64(5), h.last)
	h.mu.Lock()
	_, still := h.subs[slow]
	h.mu.Unlock()
	assert.False(t, still)
	for range 100 {
		h.kick() // never blocks
	}
}

func TestToEvent(t *testing.T) {
	t.Parallel()
	at := time.Unix(100, 0)
	sess := &domain.Ticket{ID: "js-s", Kind: domain.KindSession, Status: domain.StatusClosed, Resolution: "crashed"}
	ev := toEvent(store.HistoryEntry{Seq: 3, TicketID: "js-s", At: at, Op: "close", Revision: 4, Diff: json.RawMessage(`{"resolution":"crashed"}`)}, sess)
	want := rpc.Event{
		Seq: 3, Time: at, Kind: rpc.EventKindSession, Op: rpc.OpSessionCrash, ID: "js-s", Revision: 4,
		TicketKind: domain.KindSession, Status: domain.StatusClosed, Resolution: "crashed",
	}
	assert.Equal(t, want, ev)

	run := &domain.Ticket{ID: "js-r", Kind: domain.KindRun, Status: domain.StatusOpen, Fields: json.RawMessage(`{"workflow":"w","state":"needs_human"}`)}
	ev = toEvent(store.HistoryEntry{Seq: 4, TicketID: "js-r", Op: "update", Diff: json.RawMessage(`{"fields":{"workflow":"w","state":"needs_human"}}`)}, run)
	assert.Equal(t, rpc.EventKindRun, ev.Kind)
	assert.Equal(t, rpc.OpRunState, ev.Op)
	assert.Equal(t, domain.RunNeedsHuman, ev.State)

	ev = toEvent(store.HistoryEntry{Seq: 5, TicketID: "js-t", Op: "label_add", Diff: json.RawMessage(`{"label":"needs-human"}`)}, nil)
	assert.Equal(t, rpc.EventKindTicket, ev.Kind)
	assert.Equal(t, "needs-human", ev.Label)
	require.True(t, eventMatches(rpc.EventsSubscribeParams{Labels: []string{"needs-human"}}, ev))
	assert.False(t, eventMatches(rpc.EventsSubscribeParams{Kinds: []string{rpc.EventKindRun}}, ev))
	assert.False(t, eventMatches(rpc.EventsSubscribeParams{Labels: []string{"other"}}, ev))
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

// turnRow replays a task created at minute 0 with the given history.
func turnRow(t *testing.T, h hist, closedAt int, now int, busy bool) rpc.TimelineRow {
	t.Helper()
	tk := domain.Ticket{ID: "js-t", Kind: domain.KindTask, Status: domain.StatusOpen, CreatedAt: tm(0)}
	if closedAt > 0 {
		tk.Status, tk.ClosedAt = domain.StatusClosed, tm(closedAt)
	}
	full := hist{}.add(0, "admin", "create", map[string]any{})
	full = append(full, h...)
	for i := range full {
		full[i].Seq = int64(i + 1)
	}
	return timelineRow(&config.Config{}, tk, store.Thread{History: full}, tm(now), func(string) bool { return busy })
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

// TestTimelineTurnsPairs (JOB-184): turns inside a claim are listed with
// their stop reason, in order.
func TestTimelineTurnsPairs(t *testing.T) {
	t.Parallel()
	h := hist{}.add(1, "s1", "claim", nil).
		add(2, "s1", domain.OpTurnStart, nil).turnEnd(5, "s1", "end_turn").
		add(10, "s1", domain.OpTurnStart, nil).turnEnd(12, "s1", "cancelled").
		add(13, "s1", "close", map[string]any{"resolution": "done"})
	s := workingSeg(t, turnRow(t, h, 13, 20, false))
	assert.Equal(t, []rpc.TimelineTurn{
		{Start: tm(2), End: tm(5), Stop: "end_turn"},
		{Start: tm(10), End: tm(12), Stop: "cancelled"},
	}, s.Turns)
}

// TestTimelineTurnsNone (JOB-184): a claim without turn rows has no list, so
// it is drawn as held and not as idle.
func TestTimelineTurnsNone(t *testing.T) {
	t.Parallel()
	h := hist{}.add(1, "s1", "claim", nil).add(9, "s1", "close", map[string]any{"resolution": "done"})
	s := workingSeg(t, turnRow(t, h, 9, 20, false))
	assert.Nil(t, s.Turns)
}

// TestTimelineTurnsCutByClose (JOB-184): a turn that closed its ticket writes
// turn_end after the close. It is clipped to the claim and keeps its stop.
func TestTimelineTurnsCutByClose(t *testing.T) {
	t.Parallel()
	h := hist{}.add(1, "s1", "claim", nil).
		add(2, "s1", domain.OpTurnStart, nil).
		add(6, "s1", "close", map[string]any{"resolution": "done"}).
		turnEnd(8, "s1", "end_turn")
	row := turnRow(t, h, 6, 20, false)
	s := workingSeg(t, row)
	assert.Equal(t, []rpc.TimelineTurn{{Start: tm(2), End: tm(6), Stop: "end_turn"}}, s.Turns)
	assert.Equal(t, tm(6), s.End)
}

// TestTimelineTurnsMissingEnd (JOB-184): a turn with no turn_end (the
// controller stopped) ends at the next turn_start of the session, or at the
// claim's end. It runs only as the last turn of an open claim whose session
// is in a turn now.
func TestTimelineTurnsMissingEnd(t *testing.T) {
	t.Parallel()
	h := hist{}.add(1, "s1", "claim", nil).
		add(2, "s1", domain.OpTurnStart, nil).
		add(7, "s1", domain.OpTurnStart, nil)

	// Open claim, session in a turn: the last turn runs, the first is cut.
	s := workingSeg(t, turnRow(t, h, 0, 20, true))
	require.Len(t, s.Turns, 2)
	assert.Equal(t, rpc.TimelineTurn{Start: tm(2), End: tm(7)}, s.Turns[0])
	assert.Equal(t, rpc.TimelineTurn{Start: tm(7)}, s.Turns[1])

	// Open claim, session not in a turn: nothing is shown as running.
	s = workingSeg(t, turnRow(t, h, 0, 20, false))
	require.Len(t, s.Turns, 2)
	assert.Equal(t, tm(20), s.Turns[1].End, "ends at the claim's end, now")

	// Closed claim: the last turn ends at the close even if the session is busy.
	h2 := append(hist{}, h...).add(15, "s1", "close", map[string]any{"resolution": "done"})
	s = workingSeg(t, turnRow(t, h2, 15, 20, true))
	assert.Equal(t, tm(15), s.Turns[1].End)
}

// TestTimelineTurnsOutsideClaim (JOB-184): turn rows that fall in no claim
// of their session are dropped, and a turn belongs to its own session's claim.
func TestTimelineTurnsOutsideClaim(t *testing.T) {
	t.Parallel()
	h := hist{}.
		add(1, "s1", domain.OpTurnStart, nil).turnEnd(2, "s1", "end_turn"). // before any claim
		add(3, "s1", "claim", nil).
		add(4, "s1", domain.OpTurnStart, nil).turnEnd(5, "s1", "end_turn").
		add(6, "s1", "release", map[string]any{"reason": "later"}).
		add(7, "s1", domain.OpTurnStart, nil).turnEnd(8, "s1", "end_turn"). // after the release
		add(9, "s2", "claim", nil).
		add(10, "s1", domain.OpTurnStart, nil).turnEnd(11, "s1", "end_turn"). // s1 does not hold it
		add(12, "s2", domain.OpTurnStart, nil).turnEnd(13, "s2", "end_turn").
		add(14, "s2", "close", map[string]any{"resolution": "done"})
	row := turnRow(t, h, 14, 20, false)
	var work []rpc.TimelineSegment
	for _, s := range row.Segments {
		if s.State == rpc.TimelineWorking {
			work = append(work, s)
		}
	}
	require.Len(t, work, 2)
	assert.Equal(t, []rpc.TimelineTurn{{Start: tm(4), End: tm(5), Stop: "end_turn"}}, work[0].Turns)
	assert.Equal(t, []rpc.TimelineTurn{{Start: tm(12), End: tm(13), Stop: "end_turn"}}, work[1].Turns)
}

// TestTimelineTurnsRetry (JOB-184): a failed attempt keeps the turns it ran.
func TestTimelineTurnsRetry(t *testing.T) {
	t.Parallel()
	one := 1
	h := hist{}.add(1, "s1", "claim", nil).
		add(2, "s1", domain.OpTurnStart, nil).turnEnd(4, "s1", "error").
		add(5, "s1", "release", map[string]any{"reason": "tests failed", "failures": one})
	s := workingSeg(t, turnRow(t, h, 0, 20, false))
	assert.Equal(t, rpc.TimelineRetry, s.State)
	assert.Equal(t, []rpc.TimelineTurn{{Start: tm(2), End: tm(4), Stop: "error"}}, s.Turns)
}

// TestTurnRowsAreNotActivity (JOB-184): turn rows leave the ticket's revision
// and its last activity alone, so a held ticket whose session only turns
// still ages for session_silent and the stale signals.
func TestTurnRowsAreNotActivity(t *testing.T) {
	t.Parallel()
	c, clk, _, _ := waitController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	task := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev"})
	claimed, _, err := c.store.Claim(ctx, task.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	before, err := triggers.LastActivity(ctx, c.store, claimed)
	require.NoError(t, err)

	clk.advance(10 * time.Minute)
	require.NoError(t, c.store.Record(ctx, sess.ID, task.ID, domain.OpTurnStart, struct{}{}))
	clk.advance(time.Minute)
	require.NoError(t, c.store.Record(ctx, sess.ID, task.ID, domain.OpTurnEnd, domain.TurnDiff{Stop: "end_turn"}))

	after, err := triggers.LastActivity(ctx, c.store, claimed)
	require.NoError(t, err)
	assert.Equal(t, before, after, "a turn is not activity on the ticket")
	got, err := c.store.Get(ctx, task.ID)
	require.NoError(t, err)
	assert.Equal(t, claimed.Revision, got.Revision, "a turn row does not bump the revision")
	hist, err := store.History(ctx, c.store, task.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.OpTurnEnd, hist[len(hist)-1].Op)
}
