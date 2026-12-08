package triggers

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// listSpy records the filter of every List.
type listSpy struct {
	store.Store
	lists []store.Filter
}

func (l *listSpy) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	l.lists = append(l.lists, f)
	return l.Store.List(ctx, f)
}

type spyHost struct {
	Host
	s store.Store
}

func (h spyHost) Store() store.Store { return h.s }

func mkRun(t *testing.T, s store.Store, workflow string) domain.Ticket {
	t.Helper()
	f, err := json.Marshal(domain.RunFields{Workflow: workflow, State: domain.RunRunning})
	require.NoError(t, err)
	r, err := store.Create(t.Context(), s, "admin", store.NewTicket{Project: "js", Kind: domain.KindRun, Title: workflow, Fields: f})
	require.NoError(t, err)
	return r
}

// TestWorkflowTickets (#1299): the store filters runs by workflow, so a
// pass reads only the trigger's own runs, however many other runs exist.
func TestWorkflowTickets(t *testing.T) {
	t.Parallel()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "j.db"), sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	own := mkRun(t, st, "scan-fix")
	other := mkRun(t, st, "pr-work")
	sf, err := json.Marshal(domain.StepFields{Run: own.ID, Step: "fix"})
	require.NoError(t, err)
	step, err := store.Create(t.Context(), st, "admin", store.NewTicket{Project: "js", Kind: domain.KindStep, Title: "fix", ParentID: own.ID, Fields: sf})
	require.NoError(t, err)
	osf, err := json.Marshal(domain.StepFields{Run: other.ID, Step: "implement"})
	require.NoError(t, err)
	otherStep, err := store.Create(t.Context(), st, "admin", store.NewTicket{Project: "js", Kind: domain.KindStep, Title: "implement", ParentID: other.ID, Fields: osf})
	require.NoError(t, err)

	spy := &listSpy{Store: st}
	e := New(spyHost{s: spy})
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

// detectHost is a Host with the few methods Detect reaches for the
// store-only signals.
type detectHost struct {
	Host
	s   store.Store
	now time.Time
}

func (h detectHost) Store() store.Store                                  { return h.s }
func (h detectHost) Now() time.Time                                      { return h.now }
func (h detectHost) WaitsOnQuestion(context.Context, domain.Ticket) bool { return false }

// TestDetectSharesReads (#1404): step_idle and needs_human reuse the steps
// and the needs-human list that the own-workflow filter already read in
// the same Detect. Counts List calls with 6 own runs, 4 other runs and
// 2 steps each: 1 run list for the workflow, 1 for step_idle, 1 for
// needs_human, 10 step lists (own runs read once), 1 needs-human list.
func TestDetectSharesReads(t *testing.T) {
	t.Parallel()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "j.db"), sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	mk := func(workflow string, n int) {
		for range n {
			r := mkRun(t, st, workflow)
			for i, name := range []string{"a", "b"} {
				sf, err := json.Marshal(domain.StepFields{Run: r.ID, Step: name, Index: i})
				require.NoError(t, err)
				_, err = store.Create(t.Context(), st, "admin", store.NewTicket{Project: "js", Kind: domain.KindStep, Title: name, ParentID: r.ID, Fields: sf})
				require.NoError(t, err)
			}
		}
	}
	mk("scan-fix", 6)
	mk("pr-work", 4)
	for range 3 {
		_, err := store.Create(t.Context(), st, "admin", store.NewTicket{Project: "js", Kind: domain.KindTask, Title: "stuck", Labels: []string{NeedsHumanLabel}})
		require.NoError(t, err)
	}

	spy := &listSpy{Store: st}
	e := New(detectHost{s: spy, now: time.Now()})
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
