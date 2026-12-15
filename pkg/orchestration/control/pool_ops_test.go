package control_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestPoolInterrupt (JOB-206): with interrupt: queue an interrupt message
// does not cancel a running turn and is delivered after it; with
// interrupt: refuse interrupt sends to the pool fail and plain ones pass.
func TestPoolInterrupt(t *testing.T) {
	root, start := poolRootOpt(t, "1h", control.Options{MessagePoll: 50 * time.Millisecond})
	cfg, err := os.ReadFile(root.Config())
	require.NoError(t, err)
	// The dev pool is the config's last block.
	setMode := func(mode string) {
		testutil.WriteFile(t, root.Config(), append(append([]byte{}, cfg...), "    interrupt: "+mode+"\n"...), 0o600)
	}
	setMode(config.InterruptQueue)
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	show := func(id string) domain.Ticket { return getTicket(t, admin, id).Ticket }
	send := func(to string) (domain.Ticket, error) {
		f, err := json.Marshal(domain.MessageFields{To: to, Interrupt: true})
		require.NoError(t, err)
		var m domain.Ticket
		err = admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Kind: domain.KindMessage, Title: "stop that", Fields: f}, &m)
		return m, err
	}

	// A blocked turn keeps running with an interrupt message waiting.
	writeMarker(t, root, "block")
	work := createTicket(t, admin, rpc.CreateParams{Title: "b", Pool: "dev"})
	waitTurnStarted(t, root)
	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 1)
	sess := sessions[0].ID
	urgent, err := send(sess)
	require.NoError(t, err)
	// Many message polls pass in fake time; none cancels the turn.
	for range 20 {
		pass(t, root.Dir, 1)
		advance(t, root.Dir, 50*time.Millisecond)
	}
	assert.Equal(t, domain.StatusOpen, show(urgent.ID).Status, "queued until the turn ends")
	assert.Equal(t, domain.StatusInProgress, show(work.ID).Status)

	// The turn finishes the ticket, then the message is delivered.
	writeMarker(t, root, "go")
	passEventually(t, root.Dir, func() bool {
		return show(work.ID).Status == domain.StatusClosed && show(urgent.ID).Status == domain.StatusClosed
	}, "ticket closed, then message delivered")
	assert.Equal(t, "delivered", show(urgent.ID).Resolution)

	// refuse: interrupt sends fail by session id, key and pool; a plain
	// message still goes through.
	setMode(config.InterruptRefuse)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReload, struct{}{}, nil))
	_, err = send("pool:dev")
	require.ErrorIs(t, err, rpc.ErrForbidden)
	_, err = send(sess)
	require.ErrorIs(t, err, rpc.ErrForbidden)
	err = admin.Call(t.Context(), rpc.MethodSessionSend, rpc.SessionSendParams{ID: sess, Text: "stop", Interrupt: true}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden)
	err = admin.Call(t.Context(), rpc.MethodSessionSend, rpc.SessionSendParams{Pool: "dev", Key: "k", Text: "stop", Interrupt: true}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionSend, rpc.SessionSendParams{ID: sess, Text: "later"}, nil))
	// Another pool's recipient is not affected.
	_, err = send("pool:other")
	require.NoError(t, err)
}

// TestPreflightQuarantine (#728): a sandboxed pool whose host fails the
// isolation preflight is quarantined at start, before any session
// spawns, with the report as the reason. A reload once the host passes
// clears it.
func TestPreflightQuarantine(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	var seen atomic.Pointer[host.Spec]
	var opts atomic.Int32
	check := func(s host.Spec, o ...host.PreflightOption) (host.PreflightReport, error) {
		seen.Store(&s)
		opts.Store(int32(len(o)))
		if fail.Load() {
			return host.PreflightReport{Checks: []host.PreflightCheck{
				{Name: "network.pasta", Reason: "pasta not found", Hint: "install passt"},
			}}, nil
		}
		return host.PreflightReport{Checks: []host.PreflightCheck{{Name: "network.pasta", OK: true}}}, nil
	}
	root, start := poolRootOpt(t, "1m", control.Options{Preflight: check})
	cfg := fmt.Sprintf("projects:\n  js: {}\nagents:\n  fake:\n    command: %q\n    args: [fake-agent]\npools:\n  dev:\n    project: js\n    agent: fake\n    max_sessions: 1\n    idle_timeout: 1m\n    dir: %q\n    sandbox: {backend: bubblewrap, network: pasta, deny: [10.0.0.0/8], dns_check: example.com}\n  plain:\n    project: js\n    agent: fake\n    max_sessions: 1\n    idle_timeout: 1m\n    dir: %q\n", os.Args[0], root.Dir, root.Dir)
	controltest.WriteConfig(t, root, cfg)
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	status := func() rpc.PoolStatusResult {
		st := poolStatus(t, admin)
		return st
	}

	createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	pass(t, root.Dir, 2)
	st := status()
	assert.Contains(t, st.Quarantined["dev"], "FAIL network.pasta: pasta not found")
	assert.Contains(t, st.Quarantined["dev"], "fix: install passt")
	assert.NotContains(t, st.Quarantined, "plain", "an unisolated pool is not checked")
	require.NotNil(t, seen.Load())
	require.NotNil(t, seen.Load().Sandbox)
	assert.Equal(t, "pasta", seen.Load().Sandbox.Network)
	assert.Equal(t, []string{"10.0.0.0/8"}, seen.Load().Sandbox.Deny, "deny reaches Preflight for its nft check")
	assert.Equal(t, int32(1), opts.Load(), "dns_check adds WithDNSCheck")

	sessions := sessionTickets(t, admin)
	assert.Empty(t, sessions, "no spawn while quarantined")
	esc := listTickets(t, admin, rpc.ListParams{Label: "needs-human"})
	require.Len(t, esc, 1)
	assert.Contains(t, esc[0].Body, "fix: install passt")

	fail.Store(false)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReload, struct{}{}, nil))
	assert.Empty(t, status().Quarantined, "a passing preflight after reload clears it")
}

// TestPreflightSharedParallel (JOB-102): pools that ask for the same
// isolation share one check, and distinct checks run at once, so a
// reload of many sandboxed pools is not one dns_check per pool in
// series. Every pool still gets its own quarantine.
func TestPreflightSharedParallel(t *testing.T) {
	var calls, arrived atomic.Int32
	both := make(chan struct{})
	var overlapped atomic.Bool
	check := func(host.Spec, ...host.PreflightOption) (host.PreflightReport, error) {
		calls.Add(1)
		// The two distinct checks meet here: run in series, the first
		// would wait out the timeout alone.
		if arrived.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
			overlapped.Store(true)
		case <-time.After(10 * time.Second):
		}
		return host.PreflightReport{Checks: []host.PreflightCheck{{Name: "network.pasta", Reason: "pasta not found"}}}, nil
	}
	root, start := poolRootOpt(t, "1m", control.Options{Preflight: check})
	pool := func(name, deny string) string {
		return fmt.Sprintf("  %s:\n    project: js\n    agent: fake\n    max_sessions: 1\n    idle_timeout: 1m\n    dir: %q\n    sandbox: {backend: bubblewrap, network: pasta, deny: [%s], dns_check: example.com}\n", name, root.Dir, deny)
	}
	cfg := fmt.Sprintf("projects:\n  js: {}\nagents:\n  fake:\n    command: %q\n    args: [fake-agent]\npools:\n", os.Args[0]) +
		pool("a", "10.0.0.0/8") + pool("b", "10.0.0.0/8") + pool("c", "192.168.0.0/16")
	controltest.WriteConfig(t, root, cfg)
	stop := start()
	defer stop()
	pass(t, root.Dir, 1)

	assert.Equal(t, int32(2), calls.Load(), "a and b share one check, c has its own")
	assert.True(t, overlapped.Load(), "distinct checks run in parallel")
	admin := dial(t, root.AdminSocket())
	st := poolStatus(t, admin)
	for _, p := range []string{"a", "b", "c"} {
		assert.Contains(t, st.Quarantined[p], "FAIL network.pasta: pasta not found", p)
	}
}

// The pr-work step gates as packs/github declares them (JOB-10).
const nonPRWorkYAML = `projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
pools:
  dev: {project: js, agent: fake, max_sessions: 1, idle_timeout: 1m, dir: %q}
workflows:
  pr-work:
    vars: [task]
    steps:
      - {id: implement, pool: dev, title: "Implement {{.task}}", prompt: x}
      - {id: review-merge, pool: dev, title: "Review {{.task}}", prompt: x, when: {step: implement, outcome: pr}}
      - {id: post-merge, pool: dev, title: "Post-merge {{.task}}", prompt: x, when: {step: implement, outcome: pr}}
`

// TestNonPRWork (JOB-10): implement closing with outcome done skips
// review-merge and post-merge and the run closes done; outcome pr runs
// both.
func TestNonPRWork(t *testing.T) {
	root, start := poolRoot(t, "1m")
	testutil.WriteFile(t, root.Config(), fmt.Appendf(nil, nonPRWorkYAML, os.Args[0], root.Dir), 0o600)
	_, err := config.LoadFile(root.Config())
	require.NoError(t, err)
	outcome := filepath.Join(root.Dir, "outcome")
	testutil.WriteText(t, outcome, "done\n")
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())

	finished := func(id string) func() bool {
		return func() bool { return showRun(t, admin, id).Run.Status == domain.StatusClosed }
	}
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"task": "run a check"}, Key: "no-pr"})
	passEventually(t, root.Dir, finished(r.Run.ID), "run with outcome done did not finish")
	got := showRun(t, admin, r.Run.ID)
	assert.Equal(t, "done", got.Run.Resolution)
	s := stepByName(t, got)
	assert.Equal(t, "done", s["implement"].Resolution)
	for _, n := range []string{"review-merge", "post-merge"} {
		assert.Equal(t, domain.StepSkipped, s[n].Resolution, n)
	}

	// A code change: outcome pr opens both steps; the fake agent closes
	// them in turn (it keeps closing with pr, which later steps ignore).
	testutil.WriteText(t, outcome, "pr\n")
	r = startRun(t, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"task": "fix a bug"}, Key: "pr"})
	passEventually(t, root.Dir, finished(r.Run.ID), "run with outcome pr did not finish")
	got = showRun(t, admin, r.Run.ID)
	assert.Equal(t, "done", got.Run.Resolution)
	for n, st := range stepByName(t, got) {
		assert.Equal(t, "done", st.Resolution, n)
	}
}
