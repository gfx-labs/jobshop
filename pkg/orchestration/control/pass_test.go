package control_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// passChans maps a root dir to its controller's Options.Pass channel.
var passChans sync.Map

// fakeClocks maps a root dir to the fake clock its controller runs on
// (poolRootOpt). Timers on it fire only when a test advances it.
var fakeClocks sync.Map

// clockStep is how far passEventually moves a fake clock per attempt: the
// poll, restart and message intervals poolRootOpt sets are all this long.
const clockStep = 50 * time.Millisecond

// clockBudget caps what one passEventually call advances, so a wait that
// never ends cannot spin the clock past a pool's idle_timeout (1m in most
// tests). It is far above the longest backoff chain a test waits through
// (JOB-66: 100+200+400+800ms).
const clockBudget = 30 * time.Second

// settle gives the controller a moment to arm its next timer after the
// clock moved: it returns when a timer is added, or after a short real
// wait when none comes (the controller is waiting on a host, not the
// clock). Only a bound: the loop is driven by the condition.
func settle(clk *clock.Fake) {
	done := make(chan struct{})
	stop := time.AfterFunc(5*time.Millisecond, func() { close(done) })
	defer stop.Stop()
	clk.WaitFor(clk.Waiters()+1, done)
}

// fakeClock returns the clock registered under dir, or nil.
func fakeClock(key any) *clock.Fake {
	if v, ok := fakeClocks.Load(key); ok {
		return v.(*clock.Fake)
	}
	return nil
}

// advance moves the fake clock of the controller registered under dir
// by d, firing the backoffs, restart delays and idle polls due in it.
func advance(t *testing.T, dir string, d time.Duration) {
	t.Helper()
	clk := fakeClock(dir)
	if clk == nil {
		t.Fatalf("no fake clock for %v", dir)
	}
	clk.Advance(d)
}

// withPass sets opt.Pass and registers it under dir for pass.
func withPass(dir string, opt control.Options) control.Options {
	ch := make(chan chan struct{})
	passChans.Store(dir, ch)
	opt.Pass = ch
	return opt
}

// passUntil runs supervisor passes until cond holds, failing after 50.
// For controllers on a fake clock, whose ticker never fires by itself.
func passUntil(t *testing.T, key any, cond func() bool, msg string) {
	t.Helper()
	for range 50 {
		if cond() {
			return
		}
		pass(t, key, 1)
	}
	require.True(t, cond(), msg)
}

// passEventually is require.Eventually for state the supervisor pass
// changes: test controllers tick hourly (#433), so it runs a pass before
// each check instead of waiting for a ticker. A controller on a fake clock
// (poolRootOpt) also gets the clock stepped per attempt, so a backoff or
// restart delay passes in fake time, not a real wait. Host events (a turn
// ending) still arrive on their own; the deadline only matters on failure.
func passEventually(t *testing.T, key any, cond func() bool, msg string) {
	t.Helper()
	clk := fakeClock(key)
	budget := clockBudget
	deadline := time.Now().Add(dialWait)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		pass(t, key, 1)
		if clk != nil && budget > 0 {
			clk.Advance(clockStep)
			budget -= clockStep
			settle(clk)
		} else {
			runtime.Gosched()
		}
	}
}

// pass runs n whole supervisor passes on the controller registered under
// key (its root dir, or its admin client for runRoot) and
// returns when they are done. It replaces sleeping "several ticks" before
// a negative assertion (#359). The timeout only matters on failure.
func pass(t *testing.T, key any, n int) {
	t.Helper()
	v, ok := passChans.Load(key)
	if !ok {
		t.Fatalf("no pass channel for %v", key)
	}
	ch := v.(chan chan struct{})
	for range n {
		done := make(chan struct{})
		select {
		case ch <- done:
		case <-time.After(30 * time.Second):
			t.Fatal("controller took no pass")
		}
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Fatal("pass did not finish")
		}
	}
}

// wakeRoot is hookTestRoot with a dev pool that may start one fake-agent
// session, so an agent step a callback creates gets a session.
func wakeRoot(t *testing.T, script string) config.Root {
	t.Helper()
	root := controltest.NewRoot(t, `pack: pack.cue
projects: {js: {}}
agents:
  fake:
    command: `+os.Args[0]+`
    args: [fake-agent]
`)
	pack := `packs: test: {
path: "."
prefix: ""
vars: {}
pools: {
  dev: {
    project: "js"
    agent: "fake"
    max_sessions: 1
    dir: "$ROOT"
  }
}
workflows: {
  dynamic: {
    project: "js"
    on_start: "hooks.star:begin"
    on_step_completed: "hooks.star:completed"
  }
}
}
`
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "pack.cue"), []byte(strings.ReplaceAll(pack, "$ROOT", root.Dir)), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "hooks.star"), []byte(script), 0o600))
	_, err := config.Load(root)
	require.NoError(t, err)
	return root
}

// TestCallbackStepsStartWithoutTicker (JOB-193): the ticker never fires
// and no test pass runs after the controller's first. A callback creates
// a command step, which runs and closes; the next callback creates an
// agent step in a pool with no session, which gets one and claims the
// step. Each step used to wait for the next 30s tick.
func TestCallbackStepsStartWithoutTicker(t *testing.T) {
	t.Parallel()
	root := wakeRoot(t, `def begin(run):
    return [start_step(id="gate", type="command", pool="dev", run="printf 'outcome: ready\\n'")]

def completed(run, step):
    if step.id == "gate":
        return [start_step(id="review", pool="dev", prompt="Review it", needs=["gate"])]
    return [finish_run(outcome="done")]
`)
	// The fake clock never advances, so no ticker or poll timer fires.
	c := controltest.Start(t, root, control.Options{})
	var started rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic"}, &started)

	require.Eventually(t, func() bool {
		return hookRun(t, c, started.Run.ID).Run.Status == domain.StatusClosed
	}, controltest.DialWait, 10*time.Millisecond, "callback steps did not run without a ticker")

	run := hookRun(t, c, started.Run.ID)
	assert.Equal(t, "done", run.Run.Resolution)
	require.Len(t, run.Steps, 2)
	for _, step := range run.Steps {
		assert.Equal(t, domain.StatusClosed, step.Status)
		assert.Equal(t, "done", step.Resolution)
	}

	// Loop check: with nothing due, passes apply no invocation, so no
	// pass asks for another.
	audit := func() int {
		var records []store.Record
		c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{Run: started.Run.ID}, &records)
		return len(records)
	}
	assert.Equal(t, 3, audit(), "begin, gate completed, review completed")
	c.Pass(5)
	assert.Equal(t, 3, audit(), "passes with nothing due apply no invocation")
}

// TestIdleRunAppliesNoInvocationPerPass (JOB-193): a run waiting on an
// open step has nothing due, so passes (which kick the callback worker)
// apply no new invocation and so wake no further pass.
func TestIdleRunAppliesNoInvocationPerPass(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, routingHooks)
	c := controltest.Start(t, root, control.Options{})
	var started rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic", Key: "idle", Inputs: map[string]any{"task": "x"}}, &started)
	c.PassUntil(func() bool { return len(hookRun(t, c, started.Run.ID).Steps) == 1 }, "start hook did not create work")
	records := func() []store.Record {
		var out []store.Record
		c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{Run: started.Run.ID}, &out)
		return out
	}
	before := records()
	require.Len(t, before, 1)
	c.Pass(10)
	assert.Equal(t, before, records(), "no invocation is created or changed by passes")
}
