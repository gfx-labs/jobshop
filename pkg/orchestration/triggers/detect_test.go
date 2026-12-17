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
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

type detectHarness struct {
	t   *testing.T
	h   *stubHost
	eng *Engine
	tr  config.Trigger
}

func newDetectHarness(t *testing.T) *detectHarness {
	t.Helper()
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
	eng, h := newTestHarness(t, &config.Config{Triggers: map[string]config.Trigger{"scan": tr}})
	return &detectHarness{t: t, h: h, eng: eng, tr: tr}
}

func (d *detectHarness) keys() []string {
	d.t.Helper()
	found, err := d.eng.Detect(d.t.Context(), d.h.cfg, d.tr, nil)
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
	tk := storetest.CreateTicket(t, d.h.st, store.NewTicket{Title: "x", Pool: "dev"})
	storetest.CreateTicket(t, d.h.st, store.NewTicket{Title: "orphan", Pool: "gone"})
	assert.Empty(t, d.keys(), "fresh ticket")

	d.h.clk.Advance(30 * time.Minute)
	storetest.AddComment(t, d.h.st, "admin", tk.ID, "touch")
	d.h.clk.Advance(50 * time.Minute)
	assert.Empty(t, d.keys(), "a comment resets the clock")
	d.h.clk.Advance(11 * time.Minute)
	assert.Equal(t, []string{"scan:ready_unclaimed:" + tk.ID}, d.keys(), "orphans are not ready_unclaimed")
}

func TestScanReadyUnclaimedSinceUnblock(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	blocked := func() (domain.Ticket, domain.Ticket) {
		step := storetest.CreateTicket(t, d.h.st, store.NewTicket{Title: "step", Pool: "dev"})
		b := storetest.CreateTicket(t, d.h.st, store.NewTicket{Title: "blocker"})
		storetest.AddEdge(t, d.h.st, domain.Edge{From: step.ID, To: b.ID, Kind: domain.EdgeBlocks})
		return step, b
	}
	// Blocker closed 2h ago: the step is idle.
	old, ob := blocked()
	storetest.Close(t, d.h.st, ob.ID, "done")
	// Created 2h ago, blocker closes 1m ago: not idle.
	fresh, fb := blocked()
	d.h.clk.Advance(2*time.Hour - time.Minute)
	storetest.Close(t, d.h.st, fb.ID, "done")
	d.h.clk.Advance(time.Minute)

	keys := d.keys()
	assert.Contains(t, keys, "scan:ready_unclaimed:"+old.ID)
	assert.NotContains(t, keys, "scan:ready_unclaimed:"+fresh.ID)
}

func TestScanStepAndSession(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	run := storetest.CreateRun(t, d.h.st, "work", "w1", nil)
	step := storetest.CreateStep(t, d.h.st, run.ID, "a", "dev", 0)
	sess := storetest.CreateSession(t, d.h.st, "dev")
	storetest.Claim(t, d.h.st, step.ID, sess.ID)

	d.h.clk.Advance(31 * time.Minute)
	assert.Equal(t, []string{"scan:session_silent:" + sess.ID}, d.keys(), "no journal yet")

	// Journal output resets session_silent; the step still ages.
	d.h.journalAt[sess.ID] = d.h.clk.Now()
	d.h.clk.Advance(28 * time.Minute)
	assert.Empty(t, d.keys())
	d.h.clk.Advance(3 * time.Minute)
	assert.ElementsMatch(t, []string{"scan:step_idle:" + step.ID, "scan:session_silent:" + sess.ID}, d.keys())
}

func TestScanNeedsHumanAndBlocked(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	run := storetest.CreateRun(t, d.h.st, "work", "w1", nil)
	d.h.markNeedsHuman(run)
	// An escalation ticket is covered by its run.
	storetest.CreateTicket(t, d.h.st, store.NewTicket{Title: "Escalate", Labels: []string{NeedsHumanLabel}, Meta: json.RawMessage(`{"run":{"id":"` + run.ID + `"}}`)})
	nh := storetest.CreateTicket(t, d.h.st, store.NewTicket{Title: "waits", Pool: "plan", Labels: []string{NeedsHumanLabel}, DeferUntil: d.h.clk.Now().Add(5 * time.Hour)})
	bl := storetest.CreateTicket(t, d.h.st, store.NewTicket{Title: "blocked", Pool: "plan", Labels: []string{BlockedLabel}, DeferUntil: d.h.clk.Now().Add(5 * time.Hour)})

	d.h.clk.Advance(2*time.Hour + time.Minute)
	assert.Equal(t, []string{"scan:needs_human:" + run.ID}, d.keys(), "deferred tickets wait from their defer time")
	d.h.clk.Advance(5 * time.Hour)
	assert.ElementsMatch(t, []string{"scan:needs_human:" + run.ID, "scan:needs_human:" + nh.ID, "scan:blocked:" + bl.ID}, d.keys())
}

func TestScanCheckSignal(t *testing.T) {
	t.Parallel()
	d := newDetectHarness(t)
	assert.Empty(t, d.keys(), "check fails: no finding")

	out := "issue-7 open, no run\n\nissue-9\n"
	d.h.runCheck = func(context.Context, string) (CommandRun, error) { return CommandRun{Stdout: out}, nil }
	found, err := d.eng.Detect(t.Context(), d.h.cfg, d.tr, nil)
	require.NoError(t, err)
	require.Len(t, found, 2)
	assert.Equal(t, Finding{Signal: "issue_no_run", Subject: "issue-7", Detail: "open, no run"}, found[0])
	assert.Equal(t, "issue-9", found[1].Subject)

	// An issue with an open run in the same repo (meta.github) is not a
	// finding; the same number in another repo still is (#183).
	out = "#12\n13\n"
	storetest.CreateTicket(t, d.h.st, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`), Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":12}}`)})
	storetest.CreateTicket(t, d.h.st, store.NewTicket{Kind: domain.KindRun, Title: "r2", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`), Meta: json.RawMessage(`{"github":{"repo":"other/repo","issue":13}}`)})
	assert.Equal(t, []string{"scan:issue_no_run:13"}, d.keys())
}
