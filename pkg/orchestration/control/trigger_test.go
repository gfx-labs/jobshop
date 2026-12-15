package control_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newClock is the fake clock the trigger tests start at.
func newClock() *clock.Fake { return clock.NewFake(time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC)) }

// Pools have max_sessions 0, so nothing claims: tests see raw trigger output.
const triggerYAML = `projects:
  js: {}
agents:
  fake:
    command: false
pools:
  dev:
    agent: fake
    dir: %[1]q
  plan:
    agent: fake
    dir: %[1]q
triggers:
  replan:
    when:
      pool: dev
      ready_below: 1
    ticket:
      pool: plan
      title: Plan next step
      priority: 1
      labels: [plan]
    cooldown: 10m
  nightly:
    when:
      cron: "0 6 * * *"
    ticket:
      title: Nightly review
`

// triggerController runs a controller on root with clock clk until the
// returned stop is called.
func triggerController(t *testing.T, root config.Root, clk *clock.Fake) func() {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- control.Run(ctx, root, withPass(root.Dir, control.Options{Tick: time.Hour, Clock: clk}))
	}()
	return func() { cancel(); require.NoError(t, <-done) }
}

func TestTriggers(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, triggerYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	clk := newClock()
	stop := triggerController(t, root, clk)

	admin := dial(t, root.AdminSocket())
	byTrigger := func(name string) []domain.Ticket {
		var all []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{}, &all))
		var out []domain.Ticket
		for _, tk := range all {
			if string(tk.Meta) == `{"trigger":{"name":"`+name+`"}}` {
				out = append(out, tk)
			}
		}
		return out
	}
	settle := func() { pass(t, root.Dir, 3) }

	// dev is empty: replan fires once, then waits on its open ticket.
	passUntil(t, root.Dir, func() bool { return len(byTrigger("replan")) == 1 }, "trigger")
	settle()
	plans := byTrigger("replan")
	require.Len(t, plans, 1, "no second ticket while the first is open")
	assert.Equal(t, "plan", plans[0].Pool)
	assert.Equal(t, "Plan next step", plans[0].Title)
	assert.Equal(t, []string{"plan"}, plans[0].Labels)
	assert.Empty(t, byTrigger("nightly"), "cron not due before 06:00")

	var infos []rpc.TriggerInfo
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTriggerList, nil, &infos))
	require.Len(t, infos, 2)
	assert.Equal(t, "nightly", infos[0].Name)
	assert.False(t, infos[0].Holds)
	require.NotNil(t, infos[0].NextCron)
	assert.Equal(t, time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC), infos[0].NextCron.UTC())
	assert.Equal(t, "replan", infos[1].Name)
	assert.Equal(t, plans[0].ID, infos[1].Open)
	require.NotNil(t, infos[1].LastFired)

	// Closing it starts the cooldown.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: plans[0].ID}, nil))
	clk.Advance(9 * time.Minute)
	settle()
	assert.Len(t, byTrigger("replan"), 1, "still cooling down")
	clk.Advance(2 * time.Minute)
	passUntil(t, root.Dir, func() bool { return len(byTrigger("replan")) == 2 }, "trigger")

	// Work in dev: the condition no longer holds after the ticket closes.
	var work domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "w", Pool: "dev"}, &work))
	for _, tk := range byTrigger("replan") {
		_ = admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: tk.ID}, nil)
	}
	clk.Advance(time.Hour)
	settle()
	assert.Len(t, byTrigger("replan"), 2, "dev has ready work")

	// Cron: fires once at 06:00, not again in the same slot.
	clk.Set(time.Date(2026, 11, 1, 6, 0, 30, 0, time.UTC))
	passUntil(t, root.Dir, func() bool { return len(byTrigger("nightly")) == 1 }, "trigger")
	nightly := byTrigger("nightly")[0]
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: nightly.ID}, nil))
	clk.Advance(time.Hour)
	settle()
	assert.Len(t, byTrigger("nightly"), 1, "one ticket per slot")

	// Downtime across three slots: one ticket on startup, not three.
	stop()
	clk.Set(time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC))
	stop = triggerController(t, root, clk)
	defer stop()
	admin = dial(t, root.AdminSocket())
	passUntil(t, root.Dir, func() bool { return len(byTrigger("nightly")) == 2 }, "trigger")
	for _, tk := range byTrigger("nightly") {
		_ = admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: tk.ID}, nil)
	}
	settle()
	assert.Len(t, byTrigger("nightly"), 2, "missed slots collapse into one")
}

// The check reads ./sha from the root: missing means green.
const checkYAML = `projects:
  js: {}
agents:
  fake:
    command: false
pools:
  dev:
    agent: fake
    dir: %[1]q
triggers:
  red:
    when:
      check: cat sha
    ticket:
      pool: dev
      title: Fix master
`

func TestTriggerCheck(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, checkYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	clk := newClock()
	stop := triggerController(t, root, clk)
	defer stop()
	admin := dial(t, root.AdminSocket())
	list := func() []domain.Ticket {
		var all []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{}, &all))
		return all
	}
	settle := func() { pass(t, root.Dir, 3) }
	setSHA := func(s string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "sha"), []byte(s+"\n"), 0o600))
	}

	settle()
	assert.Empty(t, list(), "check exits non-zero")
	var infos []rpc.TriggerInfo
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTriggerList, nil, &infos))
	require.Len(t, infos, 1)
	assert.Equal(t, "check exited 1", infos[0].Why)

	setSHA("abc")
	passUntil(t, root.Dir, func() bool { return len(list()) == 1 }, "trigger")
	tk := list()[0]
	assert.JSONEq(t, `{"trigger":{"name":"red","key":"red/abc"}}`, string(tk.Meta))
	assert.Contains(t, tk.Body, "abc")
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: tk.ID}, nil))
	settle()
	assert.Len(t, list(), 1, "same key does not fire again")
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTriggerList, nil, &infos))
	assert.Equal(t, "key abc already filed as "+tk.ID, infos[0].Why)

	setSHA("def")
	passUntil(t, root.Dir, func() bool { return len(list()) == 2 }, "trigger")
}

// TestTicketTrace builds trigger -> plan ticket -> dev ticket the way the
// selfdev loop does and checks that trace links all of it.
func TestTicketTrace(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, triggerYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	clk := newClock()
	stop := triggerController(t, root, clk)
	defer stop()
	admin := dial(t, root.AdminSocket())
	ctx := t.Context()

	var plan domain.Ticket
	passUntil(t, root.Dir, func() bool {
		var l []domain.Ticket
		require.NoError(t, admin.Call(ctx, rpc.MethodTicketList, rpc.ListParams{Pool: "plan"}, &l))
		if len(l) == 0 {
			return false
		}
		plan = l[0]
		return true
	}, "plan ticket filed")

	// Planner session claims the plan ticket and files a dev ticket.
	var ps rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "fake", Pool: "plan"}, &ps))
	p := dial(t, ps.Socket)
	require.NoError(t, p.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: plan.ID}, nil))
	var dev domain.Ticket
	require.NoError(t, p.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{
		Title: "Resolve #70", Pool: "dev", Body: "https://github.com/gfx-labs/jobshop/issues/70",
	}, &dev))
	require.NoError(t, p.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{Body: "filed https://github.com/gfx-labs/jobshop/issues/70"}, nil))
	require.NoError(t, p.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{}, nil))
	clk.Advance(time.Second)
	// Created by the planner after it closed the plan ticket: not a child.
	require.NoError(t, p.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "later", Pool: "dev"}, nil))

	// Dev session claims it and records the PR.
	var ds rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "fake", Pool: "dev"}, &ds))
	d := dial(t, ds.Socket)
	require.NoError(t, d.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: dev.ID}, nil))
	require.NoError(t, d.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{Body: "PR https://github.com/gfx-labs/jobshop/pull/71 head abc"}, nil))

	var tr rpc.TraceNode
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketTrace, rpc.TraceParams{ID: plan.ID}, &tr))
	assert.Equal(t, "replan", tr.Trigger)
	assert.Equal(t, "controller", tr.CreatedBy)
	assert.Equal(t, domain.StatusClosed, tr.Status)
	assert.Equal(t, []string{ps.Ticket.ID}, tr.Holders)
	assert.Equal(t, []string{"https://github.com/gfx-labs/jobshop/issues/70"}, tr.Links)
	require.Len(t, tr.Children, 1, "only the ticket filed while holding the plan")
	c := tr.Children[0]
	assert.Equal(t, dev.ID, c.ID)
	assert.Equal(t, ps.Ticket.ID, c.CreatedBy)
	assert.Equal(t, []string{ds.Ticket.ID}, c.Holders)
	assert.Equal(t, []string{
		"https://github.com/gfx-labs/jobshop/issues/70",
		"https://github.com/gfx-labs/jobshop/pull/71",
	}, c.Links)

	// A session traces its current ticket with no id.
	var own rpc.TraceNode
	require.NoError(t, d.Call(ctx, rpc.MethodTicketTrace, rpc.TraceParams{}, &own))
	assert.Equal(t, dev.ID, own.ID)
}

const runTriggerYAML = `projects:
  js: {}
agents:
  fake:
    command: false
pools:
  dev:
    agent: fake
    dir: %[1]q
workflows:
  fix:
    vars: [sha]
    steps:
      - {id: fix, pool: dev, title: "Fix {{.sha}}", prompt: "Fix master at {{.sha}}"}
triggers:
  red:
    when:
      check: cat sha
    run:
      workflow: fix
      vars: {sha: "{{.check_output}}"}
      key: "red-{{.check_output}}"
`

// A check trigger with run: starts one run per check output.
func TestTriggerRun(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, runTriggerYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	clk := newClock()
	stop := triggerController(t, root, clk)
	defer stop()
	admin := dial(t, root.AdminSocket())
	runs := func() []domain.Ticket {
		var out []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodRunList, rpc.RunListParams{}, &out))
		return out
	}
	settle := func() { pass(t, root.Dir, 3) }
	setSHA := func(s string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, "sha"), []byte(s+"\nextra\n"), 0o600))
	}

	setSHA("abc")
	passUntil(t, root.Dir, func() bool { return len(runs()) == 1 }, "trigger")
	var r rpc.RunResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunShow, rpc.IDParams{ID: runs()[0].ID}, &r))
	assert.Contains(t, string(r.Run.Meta), `"key":"red/abc`)
	require.Len(t, r.Steps, 1)
	assert.Equal(t, "Fix abc", r.Steps[0].Title, "first line of the output")
	var f domain.RunFields
	require.NoError(t, json.Unmarshal(r.Run.Fields, &f))
	assert.Equal(t, "red-abc", f.Key)

	settle()
	assert.Len(t, runs(), 1, "open run holds the trigger")
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: r.Run.ID}, nil))
	settle()
	assert.Len(t, runs(), 1, "same output does not start another run")

	setSHA("def")
	passUntil(t, root.Dir, func() bool { return len(runs()) == 2 }, "trigger")
}

const curateTriggerYAML = `projects:
  js: {}
agents:
  fake:
    command: false
pools:
  learn:
    agent: fake
    dir: %[1]q
workflows:
  curate:
    steps:
      - {id: curate, pool: learn, title: "Curate", prompt: "Curate"}
triggers:
  curate:
    when:
      learnings: {min: 3}
    run:
      workflow: curate
      key: curate
`

// TestTriggerLearnings: the curate trigger (#273) fires once open
// learnings reach the threshold, not again while its run is open, and
// after the run closes counts only learnings newer than that run.
func TestTriggerLearnings(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, curateTriggerYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	clk := newClock()
	stop := triggerController(t, root, clk)
	defer stop()
	admin := dial(t, root.AdminSocket())
	runs := func() []domain.Ticket {
		var out []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodRunList, rpc.RunListParams{}, &out))
		return out
	}
	learn := func(n int) {
		for i := range n {
			require.NoError(t, admin.Call(t.Context(), rpc.MethodLearnAdd, rpc.LearnParams{Kind: domain.LearningFailure, Summary: fmt.Sprint("l", i)}, nil))
		}
	}
	settle := func() { pass(t, root.Dir, 3) }

	learn(2)
	settle()
	assert.Empty(t, runs(), "below the threshold")
	learn(1)
	passUntil(t, root.Dir, func() bool { return len(runs()) == 1 }, "trigger")
	learn(5)
	settle()
	assert.Len(t, runs(), 1, "open run holds the trigger")

	// Learnings recorded before the run started do not count again.
	clk.Advance(time.Minute)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: runs()[0].ID}, nil))
	settle()
	assert.Len(t, runs(), 1, "no new learnings since the last pass")
	learn(3)
	passUntil(t, root.Dir, func() bool { return len(runs()) == 2 }, "trigger")
}

const scopedCurateYAML = `projects:
  js: {}
agents:
  fake:
    command: false
pools:
  learn:
    agent: fake
    dir: %[1]q
learnings:
  kinds: [friction, "review-*"]
workflows:
  curate:
    steps:
      - {id: curate, pool: learn, title: "Curate", prompt: "Curate"}
triggers:
  curate:
    when:
      learnings: {min: 2, kinds: ["review-*", failure], scope: ["repo:acme/widget", "pool:learn"]}
    run:
      workflow: curate
      key: curate
`

// TestTriggerLearningsFiltered: with kinds and scope (#524) the curate
// trigger counts only matching learnings; another repo's and other kinds
// do not fire it. learnings.kinds admits custom and glob kinds.
func TestTriggerLearningsFiltered(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, scopedCurateYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	stop := triggerController(t, root, newClock())
	defer stop()
	admin := dial(t, root.AdminSocket())
	runs := func() []domain.Ticket {
		var out []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodRunList, rpc.RunListParams{}, &out))
		return out
	}
	learn := func(kind, scope string) error {
		return admin.Call(t.Context(), rpc.MethodLearnAdd, rpc.LearnParams{Kind: kind, Summary: kind + " " + scope, Scope: scope}, nil)
	}
	err = learn("blocker", "global")
	require.ErrorContains(t, err, "friction, review-*", "unlisted kind names the patterns")
	require.ErrorIs(t, learn("workaround", "global"), domain.ErrInvalid, "set kinds replace the defaults")
	require.NoError(t, learn("correction", "repo:acme/widget"), "the controller's kinds stay allowed")
	require.NoError(t, learn("review-nit", "repo:other/repo"), "another repo")
	require.NoError(t, learn("friction", "repo:acme/widget"), "kind not in the trigger")
	require.NoError(t, learn("failure", "global"), "scope not in the trigger")
	pass(t, root.Dir, 3)
	assert.Empty(t, runs(), "nothing matching yet")
	require.NoError(t, learn("review-nit", "repo:acme/widget"))
	require.NoError(t, learn("failure", "pool:learn"))
	passUntil(t, root.Dir, func() bool { return len(runs()) == 1 }, "trigger")
}

const backoffYAML = `projects:
  js: {}
agents:
  fake:
    command: false
pools:
  dev:
    agent: fake
    dir: %[1]q
  plan:
    agent: fake
    dir: %[1]q
triggers:
  replan:
    when:
      pool: dev
      ready_below: 1
    ticket:
      pool: plan
      title: Plan next step
    cooldown: 10m
    cooldown_max: 40m
`

// TestTriggerCooldownMax: passes after which nothing else changed space out
// (10m, 20m, then the 40m cap), and a ticket created by anyone else resets
// the wait to the plain cooldown (JOB-229).
func TestTriggerCooldownMax(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, backoffYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	clk := newClock()
	stop := triggerController(t, root, clk)
	defer stop()
	admin := dial(t, root.AdminSocket())
	plans := func() []domain.Ticket {
		var all, out []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{}, &all))
		for _, tk := range all {
			if string(tk.Meta) == `{"trigger":{"name":"replan"}}` {
				out = append(out, tk)
			}
		}
		return out
	}
	settle := func() { pass(t, root.Dir, 3) }
	fires := func(n int) { passUntil(t, root.Dir, func() bool { return len(plans()) == n }, "trigger") }
	closeNewest := func() {
		ps := plans()
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: ps[len(ps)-1].ID}, nil))
	}
	held := func(n int, msg string) {
		settle()
		assert.Len(t, plans(), n, msg)
	}

	fires(1)
	closeNewest()
	clk.Advance(11 * time.Minute)
	held(1, "one idle pass: 20m")
	clk.Advance(10 * time.Minute)
	fires(2)
	closeNewest()
	clk.Advance(31 * time.Minute)
	held(2, "two idle passes: 40m")
	clk.Advance(10 * time.Minute)
	fires(3)
	closeNewest()
	clk.Advance(35 * time.Minute)
	held(3, "capped at 40m")

	// Something else appears: the wait is the plain cooldown again, which
	// the 36m since the close already cover.
	var other domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "new work", Project: "js"}, &other))
	clk.Advance(time.Minute)
	fires(4)
}

// TestTriggerCheckOutsideTick (JOB-109): a trigger check that takes long
// does not hold the supervisor pass. With the check blocked, a pass
// finishes, a reload returns, and another trigger's check runs and fires;
// when the slow check ends, its trigger fires.
func TestTriggerCheckOutsideTick(t *testing.T) {
	root, start := poolRoot(t, "1m")
	fifo := filepath.Join(root.Dir, "hold")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))
	cfg := fmt.Sprintf(reloadPassYAML, os.Args[0], root.Dir, fmt.Sprintf(`  a-slow:
    when: {check: "read x < %s", check_timeout: 5m}
    ticket: {title: slow-fired, pool: dev}
  b-fast:
    when: {check: "true"}
    ticket: {title: fast-fired, pool: dev}
`, fifo))
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	titles := func() []string {
		t.Helper()
		var ts []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindTask}, &ts))
		var out []string
		for _, tk := range ts {
			out = append(out, tk.Title)
		}
		slices.Sort(out)
		return out
	}

	// Before JOB-109 this pass ran a-slow's check and never finished.
	pass(t, root.Dir, 1)

	// Opening the fifo for writing returns once the check opened it to
	// read: it is running, and the pass above is already over.
	opened := make(chan *os.File, 1)
	go func() {
		f, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err != nil {
			f = nil
		}
		opened <- f
	}()
	var w *os.File
	select {
	case w = <-opened:
		require.NotNil(t, w, "open fifo")
	case <-time.After(dialWait):
		t.Fatal("the slow check never started")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, admin.Call(ctx, rpc.MethodReload, struct{}{}, nil), "reload returns while a check runs")
	passUntil(t, root.Dir, func() bool { return slices.Contains(titles(), "fast-fired") }, "the fast trigger fires while the slow check runs")
	require.NotContains(t, titles(), "slow-fired", "the slow check has not ended")

	_, err := w.WriteString("go\n")
	require.NoError(t, err)
	require.NoError(t, w.Close())
	passUntil(t, root.Dir, func() bool { return slices.Contains(titles(), "slow-fired") }, "the slow trigger fires once its check ends")
	require.Equal(t, []string{"fast-fired", "slow-fired"}, titles())
}

// TestTriggerCheckRunsOnce (JOB-109): while a trigger's check runs, later
// passes do not start it again.
func TestTriggerCheckRunsOnce(t *testing.T) {
	root, start := poolRoot(t, "1m")
	fifo := filepath.Join(root.Dir, "hold")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))
	runs := filepath.Join(root.Dir, "runs")
	cfg := fmt.Sprintf(reloadPassYAML, os.Args[0], root.Dir, fmt.Sprintf(`  slow:
    when: {check: "echo x >> %s; read x < %s; exit 1", check_timeout: 5m}
    ticket: {title: never, pool: dev}
`, runs, fifo))
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	stop := start()
	defer stop()

	pass(t, root.Dir, 1)
	opened := make(chan *os.File, 1)
	go func() {
		f, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err != nil {
			f = nil
		}
		opened <- f
	}()
	var w *os.File
	select {
	case w = <-opened:
		require.NotNil(t, w, "open fifo")
	case <-time.After(dialWait):
		t.Fatal("the check never started")
	}
	pass(t, root.Dir, 3)
	b, err := os.ReadFile(runs)
	require.NoError(t, err)
	require.Equal(t, "x\n", string(b), "three passes while the check ran started it once")

	_, err = w.WriteString("go\n")
	require.NoError(t, err)
	require.NoError(t, w.Close())
}
