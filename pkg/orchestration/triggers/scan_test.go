package triggers

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// TestWorkflowTickets (#1299): the store filters runs by workflow, so a
// pass reads only the trigger's own runs, however many other runs exist.
func TestWorkflowTickets(t *testing.T) {
	t.Parallel()
	st, _ := sqlitetest.Open(t)

	own := storetest.CreateRun(t, st, "scan-fix", "", nil)
	other := storetest.CreateRun(t, st, "pr-work", "", nil)
	step := storetest.CreateStep(t, st, own.ID, "fix", "", 0)
	otherStep := storetest.CreateStep(t, st, other.ID, "implement", "", 0)

	spy := &listSpy{Store: st}
	e := New(&stubHost{st: spy})
	o, err := e.workflowTickets(t.Context(), &scanReads{s: spy}, "scan-fix")
	require.NoError(t, err)

	assert.True(t, o.has(own.ID))
	assert.True(t, o.has(step.ID))
	assert.False(t, o.has(other.ID))
	assert.False(t, o.has(otherStep.ID))

	var runLists int
	for _, f := range spy.lists {
		if f.Kind == domain.KindRun {
			runLists++
			assert.Equal(t, "scan-fix", f.Workflow)
			assert.Equal(t, store.NoLimit, f.Limit)
		}
	}
	assert.Equal(t, 1, runLists)
	// One run list, one children list of the open run, one escalation list.
	assert.Len(t, spy.lists, 3)

	spy.lists = nil
	o, err = e.workflowTickets(t.Context(), &scanReads{s: spy}, "")
	require.NoError(t, err)
	assert.Empty(t, o.ids)
	assert.Empty(t, spy.lists)
}

// TestDetectSharesReads (#1404): step_idle and needs_human reuse the steps
// and the needs-human list that the own-workflow filter already read in
// the same Detect. Counts List calls with 6 own runs, 4 other runs and
// 2 steps each: 1 run list for the workflow, 1 for step_idle, 1 for
// needs_human, 10 step lists (own runs read once), 1 needs-human list.
func TestDetectSharesReads(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)

	mk := func(workflow string, n int) {
		for range n {
			r := storetest.CreateRun(t, st, workflow, "", nil)
			for i, name := range []string{"a", "b"} {
				storetest.CreateStep(t, st, r.ID, name, "", i)
			}
		}
	}
	mk("scan-fix", 6)
	mk("pr-work", 4)
	for range 3 {
		storetest.CreateTicket(t, st, store.NewTicket{Title: "stuck", Labels: []string{NeedsHumanLabel}})
	}
	clk.Advance(time.Second)

	spy := &listSpy{Store: st}
	e := New(&stubHost{st: spy, clk: clk})
	tr := config.Trigger{
		Run:  &config.TriggerRun{Workflow: "scan-fix"},
		When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalStepIdle}, {Signal: config.SignalNeedsHuman}}},
	}
	found, err := e.Detect(t.Context(), &config.Config{}, tr, nil)
	require.NoError(t, err)
	assert.Len(t, found, 3) // the three labeled tickets, "after" 0

	var runs, steps, human int
	for _, f := range spy.lists {
		switch {
		case f.Kind == domain.KindRun:
			runs++
		case f.ParentID != "":
			steps++
		case f.Label == NeedsHumanLabel:
			human++
		}
	}
	assert.Equal(t, 3, runs)
	assert.Equal(t, 10, steps)
	assert.Equal(t, 1, human)
}

// TestEvalScanSharesEscalationList (#1404): the holds of the findings read
// the open escalations once, not once per earlier closed run of every
// finding. 5 findings, 4 with a closed run; the 4th run's escalation is
// still open, so that finding is held and the other four fire.
func TestEvalScanSharesEscalationList(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	ctx := t.Context()

	var subjects []domain.Ticket
	for range 5 {
		subjects = append(subjects, storetest.CreateTicket(t, st, store.NewTicket{Title: "stuck", Labels: []string{NeedsHumanLabel}}))
	}
	for i, s := range subjects[:4] {
		meta, err := json.Marshal(map[string]map[string]string{Pack: {FindingMetaKey: config.SignalNeedsHuman + ":" + s.ID, "name": "other"}})
		require.NoError(t, err)
		r := storetest.CreateRun(t, st, "scan-fix", "", meta)
		storetest.Close(t, st, r.ID, "done")
		em, err := json.Marshal(map[string]map[string]string{runPack: {"id": r.ID}})
		require.NoError(t, err)
		esc := storetest.CreateTicket(t, st, store.NewTicket{Title: "esc", Labels: []string{NeedsHumanLabel}, Meta: em})
		if i < 3 {
			storetest.Close(t, st, esc.ID, "done")
		}
	}
	clk.Advance(time.Second)

	spy := &listSpy{Store: st}
	e := New(&stubHost{st: spy, clk: clk})
	tr := config.Trigger{
		Run:     &config.TriggerRun{Workflow: "scan-fix"},
		MaxOpen: 10,
		When:    config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalNeedsHuman}}},
	}
	fire, why, err := e.evalScan(ctx, &config.Config{}, "scan", tr, nil)
	require.NoError(t, err)
	assert.Len(t, fire, 4, why)
	for _, f := range fire {
		assert.NotEqual(t, subjects[3].ID, f.Subject)
	}

	var human int
	for _, f := range spy.lists {
		if f.Label == NeedsHumanLabel {
			human++
		}
	}
	assert.Equal(t, 1, human, "one needs-human list for the whole evaluation")
}

// getSpy counts Get calls by id on top of listSpy.
type getSpy struct {
	listSpy
	gets []string
}

func (g *getSpy) Get(ctx context.Context, id string) (domain.Ticket, error) {
	g.gets = append(g.gets, id)
	return g.listSpy.Get(ctx, id)
}

// TestWorkflowTicketsClosedRuns (#1412): the workflow's closed runs are not
// listed, yet an open escalation of one still belongs to the workflow, and
// one of another workflow's closed runs does not. Each run is read once.
func TestWorkflowTicketsClosedRuns(t *testing.T) {
	t.Parallel()
	st, _ := sqlitetest.Open(t)
	ctx := t.Context()

	closedRun := func(workflow string) domain.Ticket {
		r := storetest.CreateRun(t, st, workflow, "", nil)
		storetest.Close(t, st, r.ID, "done")
		return r
	}
	escalation := func(run string) domain.Ticket {
		em, err := json.Marshal(map[string]map[string]string{runPack: {"id": run}})
		require.NoError(t, err)
		return storetest.CreateTicket(t, st, store.NewTicket{Title: "esc", Labels: []string{NeedsHumanLabel}, Meta: em})
	}
	ownClosed, otherClosed := closedRun("scan-fix"), closedRun("pr-work")
	ownOpen := storetest.CreateRun(t, st, "scan-fix", "", nil)
	ownEsc, otherEsc, openEsc := escalation(ownClosed.ID), escalation(otherClosed.ID), escalation(ownOpen.ID)
	gone := escalation("js-nosuchrun")
	second := escalation(ownClosed.ID)

	spy := &getSpy{listSpy: listSpy{Store: st}}
	e := New(&stubHost{st: spy})
	o, err := e.workflowTickets(ctx, &scanReads{s: spy}, "scan-fix")
	require.NoError(t, err)

	assert.True(t, o.has(ownOpen.ID))
	assert.False(t, o.has(ownClosed.ID), "a closed run is not a finding subject")
	assert.True(t, o.has(ownEsc.ID))
	assert.True(t, o.has(second.ID))
	assert.True(t, o.has(openEsc.ID))
	assert.False(t, o.has(otherEsc.ID))
	assert.False(t, o.has(gone.ID))
	assert.ElementsMatch(t, []string{ownClosed.ID, otherClosed.ID, "js-nosuchrun"}, spy.gets, "one Get per run the open list lacks")
	for _, f := range spy.lists {
		if f.Kind == domain.KindRun {
			assert.ElementsMatch(t, []domain.Status{domain.StatusOpen, domain.StatusInProgress}, f.Statuses)
		}
	}
}

// TestEvalScanCountsOpenRunsOnly (#1412): max_open counts the trigger's
// open runs, and the read for it does not return its closed ones.
func TestEvalScanCountsOpenRunsOnly(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	ctx := t.Context()

	meta, err := json.Marshal(map[string]map[string]string{Pack: {"name": "scan"}})
	require.NoError(t, err)
	for i := range 4 {
		r := storetest.CreateRun(t, st, "scan-fix", "", meta)
		if i < 3 {
			storetest.Close(t, st, r.ID, "done")
		}
	}

	spy := &listSpy{Store: st}
	e := New(&stubHost{st: spy, clk: clk})
	tr := config.Trigger{
		Run:     &config.TriggerRun{Workflow: "scan-fix"},
		MaxOpen: 1,
		When:    config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalNeedsHuman}}},
	}
	fire, why, err := e.evalScan(ctx, &config.Config{}, "scan", tr, nil)
	require.NoError(t, err)
	assert.Empty(t, fire)
	assert.Equal(t, "1 scan runs open (max_open 1)", why)
	require.Len(t, spy.lists, 1, "held by max_open before any detection")
	assert.ElementsMatch(t, []domain.Status{domain.StatusOpen, domain.StatusInProgress}, spy.lists[0].Statuses)
	assert.Equal(t, store.NoLimit, spy.lists[0].Limit)
}

func TestDetectDefersWorkflowReads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, clk := sqlitetest.Open(t)
	own := storetest.CreateRun(t, st, "scan-fix", "", nil)
	tr := config.Trigger{
		Run:  &config.TriggerRun{Workflow: "scan-fix"},
		When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalLinearIssueNoRun}}},
	}
	spy := &listSpy{Store: st}
	var findings []Finding
	var signalErr error
	e := New(&stubHost{
		st:  spy,
		clk: clk,
		linearFound: func(context.Context, *config.Config, config.ScanSignal) ([]Finding, error) {
			return findings, signalErr
		},
	})
	findings = nil
	found, err := e.Detect(ctx, &config.Config{}, tr, nil)
	require.NoError(t, err)
	require.Empty(t, found)
	require.Empty(t, spy.lists)

	signalErr = ErrCheckPending
	_, err = e.Detect(ctx, &config.Config{}, tr, nil)
	require.ErrorIs(t, err, ErrCheckPending)
	require.Empty(t, spy.lists)

	signalErr = nil
	findings = []Finding{{Subject: "ENG-1"}, {Subject: own.ID}, {Subject: "ENG-2"}}
	found, err = e.Detect(ctx, &config.Config{}, tr, nil)
	require.NoError(t, err)
	require.Equal(t, []Finding{{Subject: "ENG-1"}, {Subject: "ENG-2"}}, found)
	require.Len(t, spy.lists, 3)
	require.Equal(t, "scan-fix", spy.lists[0].Workflow)
}

// TestTurnRowsAreNotActivity (JOB-184): turn rows leave the ticket's revision
// and its last activity alone, so a held ticket whose session only turns
// still ages for session_silent and the stale signals.
func TestTurnRowsAreNotActivity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, clk := sqlitetest.Open(t)
	sess := storetest.CreateSession(t, st, "dev")
	task := storetest.CreateTicket(t, st, store.NewTicket{Title: "work", Pool: "dev"})
	claimed, _ := storetest.Claim(t, st, task.ID, sess.ID)
	before, err := LastActivity(ctx, st, claimed)
	require.NoError(t, err)

	clk.Advance(10 * time.Minute)
	require.NoError(t, st.Record(ctx, sess.ID, task.ID, domain.OpTurnStart, struct{}{}))
	clk.Advance(time.Minute)
	require.NoError(t, st.Record(ctx, sess.ID, task.ID, domain.OpTurnEnd, domain.TurnDiff{Stop: "end_turn"}))

	after, err := LastActivity(ctx, st, claimed)
	require.NoError(t, err)
	assert.Equal(t, before, after, "a turn is not activity on the ticket")
	assert.Equal(t, claimed.Revision, storetest.Get(t, st, task.ID).Revision, "a turn row does not bump the revision")
	hist, err := store.History(ctx, st, task.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.OpTurnEnd, hist[len(hist)-1].Op)
}
