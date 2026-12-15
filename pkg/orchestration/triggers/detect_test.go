package triggers

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

type signalHost struct {
	Host
	st        store.Store
	clk       *clock.Fake
	journalAt map[string]time.Time
	check     func(cmd string) (CommandRun, error)
}

func (h *signalHost) Store() store.Store                                  { return h.st }
func (h *signalHost) Now() time.Time                                      { return h.clk.Now() }
func (h *signalHost) Log() *slog.Logger                                   { return testutil.DiscardLog() }
func (h *signalHost) Background() bool                                    { return false }
func (h *signalHost) QuarantinedPools(*config.Config) []Finding           { return nil }
func (h *signalHost) JournalAt(session string) time.Time                  { return h.journalAt[session] }
func (h *signalHost) WaitsOnQuestion(context.Context, domain.Ticket) bool { return false }

func (h *signalHost) RunCheck(_ context.Context, cmd string) (CommandRun, error) {
	if h.check == nil {
		return CommandRun{Exit: "code 1"}, nil
	}
	return h.check(cmd)
}

type detectHarness struct {
	t   *testing.T
	st  store.Store
	clk *clock.Fake
	h   *signalHost
	eng *Engine
	cfg *config.Config
	tr  config.Trigger
}

func newDetectHarness(t *testing.T) *detectHarness {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	h := &signalHost{st: st, clk: clk, journalAt: map[string]time.Time{}}
	tr := config.Trigger{
		Run: &config.TriggerRun{Workflow: "triage"},
		When: config.TriggerWhen{Scan: []config.ScanSignal{
			{Signal: config.SignalReadyUnclaimed, After: "1h"},
			{Signal: config.SignalStepIdle, After: "1h"},
			{Signal: config.SignalSessionSilent, After: "30m"},
			{Signal: config.SignalNeedsHuman, After: "2h"},
			{Signal: config.SignalBlocked, After: "1h"},
			{Signal: config.SignalIssueNoRun, Repo: "acme/widget", Check: "list-issues"},
		}},
	}
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}, "plan": {Project: "js"}},
		Triggers:       map[string]config.Trigger{"scan": tr},
	}
	return &detectHarness{t: t, st: st, clk: clk, h: h, eng: New(h), cfg: cfg, tr: tr}
}

func (d *detectHarness) keys() []string {
	d.t.Helper()
	found, err := d.eng.Detect(d.t.Context(), d.cfg, d.tr, nil)
	require.NoError(d.t, err)
	var out []string
	for _, s := range found {
		out = append(out, s.KeyWith(config.DefaultScanKeyPrefix))
	}
	return out
}

func TestScanReadyUnclaimed(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	tk := storetest.CreateTicket(t, d.st, store.NewTicket{Title: "x", Pool: "dev"})
	storetest.CreateTicket(t, d.st, store.NewTicket{Title: "orphan", Pool: "gone"})
	assert.Empty(t, d.keys(), "fresh ticket")

	d.clk.Advance(30 * time.Minute)
	_, err := store.AddComment(t.Context(), d.st, "admin", tk.ID, "touch")
	require.NoError(t, err)
	d.clk.Advance(50 * time.Minute)
	assert.Empty(t, d.keys(), "a comment resets the clock")
	d.clk.Advance(11 * time.Minute)
	assert.Equal(t, []string{"scan:ready_unclaimed:" + tk.ID}, d.keys(), "orphans are not ready_unclaimed")
}

func TestScanReadyUnclaimedSinceUnblock(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	ctx := t.Context()
	blocked := func() (domain.Ticket, domain.Ticket) {
		step := storetest.CreateTicket(t, d.st, store.NewTicket{Title: "step", Pool: "dev"})
		b := storetest.CreateTicket(t, d.st, store.NewTicket{Title: "blocker"})
		require.NoError(t, store.AddEdge(ctx, d.st, "admin", domain.Edge{From: step.ID, To: b.ID, Kind: domain.EdgeBlocks}))
		return step, b
	}
	// Blocker closed 2h ago: the step is idle.
	old, ob := blocked()
	_, err := store.Close(ctx, d.st, "admin", ob.ID, nil, "done")
	require.NoError(t, err)
	// Created 2h ago, blocker closes 1m ago: not idle.
	fresh, fb := blocked()
	d.clk.Advance(2*time.Hour - time.Minute)
	_, err = store.Close(ctx, d.st, "admin", fb.ID, nil, "done")
	require.NoError(t, err)
	d.clk.Advance(time.Minute)

	keys := d.keys()
	assert.Contains(t, keys, "scan:ready_unclaimed:"+old.ID)
	assert.NotContains(t, keys, "scan:ready_unclaimed:"+fresh.ID)
}

func TestScanStepAndSession(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	run := storetest.CreateRun(t, d.st, "work", "w1", nil)
	step := storetest.CreateStep(t, d.st, run.ID, "a", "dev", 0)
	sess := storetest.CreateSession(t, d.st, "dev")
	storetest.Claim(t, d.st, step.ID, sess.ID)

	d.clk.Advance(31 * time.Minute)
	assert.Equal(t, []string{"scan:session_silent:" + sess.ID}, d.keys(), "no journal yet")

	// Journal output resets session_silent; the step still ages.
	d.h.journalAt[sess.ID] = d.clk.Now()
	d.clk.Advance(28 * time.Minute)
	assert.Empty(t, d.keys())
	d.clk.Advance(3 * time.Minute)
	assert.ElementsMatch(t, []string{"scan:step_idle:" + step.ID, "scan:session_silent:" + sess.ID}, d.keys())
}

func TestScanNeedsHumanAndBlocked(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	ctx := t.Context()
	run := storetest.CreateRun(t, d.st, "work", "w1", nil)
	rf, err := json.Marshal(domain.RunFields{Workflow: "work", Key: "w1", State: domain.RunNeedsHuman})
	require.NoError(t, err)
	_, err = d.st.Update(ctx, "controller", run.ID, store.Update{Fields: rf})
	require.NoError(t, err)
	// An escalation ticket is covered by its run.
	storetest.CreateTicket(t, d.st, store.NewTicket{Title: "Escalate", Labels: []string{NeedsHumanLabel}, Meta: json.RawMessage(`{"run":{"id":"` + run.ID + `"}}`)})
	nh := storetest.CreateTicket(t, d.st, store.NewTicket{Title: "waits", Pool: "plan", Labels: []string{NeedsHumanLabel}, DeferUntil: d.clk.Now().Add(5 * time.Hour)})
	bl := storetest.CreateTicket(t, d.st, store.NewTicket{Title: "blocked", Pool: "plan", Labels: []string{BlockedLabel}, DeferUntil: d.clk.Now().Add(5 * time.Hour)})

	d.clk.Advance(2*time.Hour + time.Minute)
	assert.Equal(t, []string{"scan:needs_human:" + run.ID}, d.keys(), "deferred tickets wait from their defer time")
	d.clk.Advance(5 * time.Hour)
	assert.ElementsMatch(t, []string{"scan:needs_human:" + run.ID, "scan:needs_human:" + nh.ID, "scan:blocked:" + bl.ID}, d.keys())
}

func TestScanCheckSignal(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	assert.Empty(t, d.keys(), "check fails: no finding")

	out := "issue-7 open, no run\n\nissue-9\n"
	d.h.check = func(string) (CommandRun, error) { return CommandRun{Stdout: out}, nil }
	found, err := d.eng.Detect(t.Context(), d.cfg, d.tr, nil)
	require.NoError(t, err)
	require.Len(t, found, 2)
	assert.Equal(t, Finding{Signal: "issue_no_run", Subject: "issue-7", Detail: "open, no run"}, found[0])
	assert.Equal(t, "issue-9", found[1].Subject)

	// An issue with an open run in the same repo (meta.github) is not a
	// finding; the same number in another repo still is (#183).
	out = "#12\n13\n"
	storetest.CreateTicket(t, d.st, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`), Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":12}}`)})
	storetest.CreateTicket(t, d.st, store.NewTicket{Kind: domain.KindRun, Title: "r2", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`), Meta: json.RawMessage(`{"github":{"repo":"other/repo","issue":13}}`)})
	assert.Equal(t, []string{"scan:issue_no_run:13"}, d.keys())
}
