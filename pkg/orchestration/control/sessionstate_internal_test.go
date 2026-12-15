package control

import (
	"bufio"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/proc"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSessionListState (JOB-32): a closed session is listed from the
// state saved on its ticket when it ended, and an orphaned host appears
// once a supervisor pass has scanned the session directories.
func TestSessionListState(t *testing.T) {
	t.Parallel()
	c, _, _ := subController(t)
	ctx := t.Context()
	c.ctx = ctx
	list := func() map[string]rpc.SessionInfo {
		v, err := c.sessionList(ctx, scope{admin: true}, rpc.SessionListParams{All: true})
		require.NoError(t, err)
		out := map[string]rpc.SessionInfo{}
		for _, i := range v.([]rpc.SessionInfo) {
			out[i.ID] = i
		}
		return out
	}

	// A closed session whose host wrote an exit file and a journal.
	sess := mkSession(t, c)
	dir := c.root.SessionDir(sess.ID)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, host.ExitFile), []byte(`{"reason":"agent exited"}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, host.JournalFile), []byte(`{"seq":7,"t":1762387200000,"dir":"out"}`+"\n"), 0o600))
	_, err := store.Close(ctx, c.store, "controller", sess.ID, nil, "done")
	require.NoError(t, err)
	c.endSession(ctx, c.config(), sess.ID, "test")

	// The directory goes; the listing does not read it.
	require.NoError(t, os.RemoveAll(dir))
	got := list()[sess.ID]
	assert.Equal(t, "agent exited", got.Exit)
	assert.Equal(t, int64(7), got.Seq)
	assert.False(t, got.Alive)
	assert.False(t, got.Orphan)

	// An orphan: a locked session directory no ticket names, made after
	// the first pass, so it is listed only after the next one.
	c.scanSessions(t.Context())
	odir := c.root.SessionDir("js-orphan")
	require.NoError(t, os.MkdirAll(odir, 0o700))
	lf, err := os.Create(filepath.Join(odir, proc.LockFile))
	require.NoError(t, err)
	t.Cleanup(func() { _ = lf.Close() })
	require.NoError(t, syscall.Flock(int(lf.Fd()), syscall.LOCK_EX))
	require.NoError(t, os.WriteFile(filepath.Join(odir, proc.SupervisorPidFile), strconv.AppendInt(nil, int64(os.Getpid()), 10), 0o600))
	assert.NotContains(t, list(), "js-orphan", "no pass has seen it")

	c.scanSessions(t.Context())
	o, ok := list()["js-orphan"]
	require.True(t, ok, "the pass found the orphan")
	assert.True(t, o.Orphan)
	assert.True(t, o.Alive)
	assert.Equal(t, os.Getpid(), o.HostPid)

	// The host stops: the next request drops it before any pass. Closing
	// the file does not drop the flock at once: a process another parallel
	// test forks in that moment holds a copy of the descriptor until it
	// execs, and the lock lives as long as any copy (JOB-71). Wait for the
	// lock to be gone, as a real host's exit would have made it, so the
	// listing cannot see it flip between its two liveness checks.
	require.NoError(t, lf.Close())
	require.Eventually(t, func() bool { return !session.HostAlive(odir) }, time.Minute, time.Millisecond, "flock released")
	assert.NotContains(t, list(), "js-orphan")
}

// TestBackfillEnded (JOB-32): sessions closed before Ended existed get it
// from their directory on a supervisor pass.
func TestBackfillEnded(t *testing.T) {
	t.Parallel()
	c, _, _ := subController(t)
	ctx := t.Context()
	c.ctx = ctx
	sess := mkSession(t, c)
	dir := c.root.SessionDir(sess.ID)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, host.ExitFile), []byte(`{"reason":"old exit"}`), 0o600))
	_, err := store.Close(ctx, c.store, "controller", sess.ID, nil, "done")
	require.NoError(t, err)

	c.scanSessions(t.Context())
	got, err := c.store.Get(ctx, sess.ID)
	require.NoError(t, err)
	f, err := domain.DecodeFields[domain.SessionFields](got)
	require.NoError(t, err)
	require.NotNil(t, f.Ended)
	assert.Equal(t, "old exit", f.Ended.Exit)
	assert.True(t, c.endedFilled)
}

// TestSessionDirArgExpands (#566): ${SESSION_DIR} in a pack's agent args
// loads without an escape and the controller expands it at session start.
func TestSessionDirArgExpands(t *testing.T) {
	dir := t.TempDir()
	pack := filepath.Join(dir, "pk")
	require.NoError(t, os.MkdirAll(pack, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(pack, packpkg.CUEFileName),
		[]byte(`packs: pk: {path: ".", prefix: "", vars: {n: 1}
agents: j: {command: "/bin/true", args: ["acp", "--socket", "${SESSION_DIR}/jcode.sock"]}
pools: dev: {agent: "j", dir: "/tmp", prompt: "x 1"}
}`), 0o600))
	c, _, _ := scanControllerYAML(t, "projects: {js: {}}\npack: "+filepath.Join(pack, packpkg.CUEFileName)+"\n# %[1]s\n")
	spec, _, err := c.hostSpec(domain.Ticket{ID: "js-s1", Pool: "dev"}, domain.SessionFields{Agent: "j"})
	require.NoError(t, err)
	assert.Equal(t, []string{"acp", "--socket", filepath.Join(c.root.SessionDir("js-s1"), "jcode.sock")}, spec.Args)
}

const pruneYAML = quietYAML + "sessions: {prune_after: 7d}\n"

// pruneFixture writes a session dir with kept and removable files.
func pruneFixture(t *testing.T, c *Controller, id string) {
	t.Helper()
	dir := c.root.SessionDir(id)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "scratch"), 0o700))
	for _, f := range []string{"journal.ndjson", "journal.idx", "spec.json", "exit.json", "host.log", "host.pid", "isolation.json", "scratch/tmp"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, f), []byte("x"), 0o600))
	}
}

func dirFiles(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []string
	for _, e := range ents {
		out = append(out, e.Name())
	}
	return out
}

// TestPruneSessions (#1324): with sessions.prune_after set, a closed
// session whose host is dead and which closed longer ago than the age loses
// everything but its journal, index, spec and exit files. A young one, an
// open one, one with no ticket and one whose host still runs are kept
// whole. A fake clock moves the ages; nothing sleeps.
func TestPruneSessions(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, clk, _ := offTickController(t, pruneYAML, &log)
	ctx := t.Context()

	mk := func(closed bool) domain.Ticket {
		s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
		pruneFixture(t, c, s.ID)
		if closed {
			_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
			require.NoError(t, err)
		}
		return s
	}
	old := mk(true)
	oldLive := mk(true)
	open := mk(false)
	clk.advance(10 * 24 * time.Hour)
	young := mk(true)
	pruneFixture(t, c, "js-s-noticket")

	c.hostAlive = func(dir string) bool { return filepath.Base(dir) == oldLive.ID }
	pass := func() {
		c.scanSessions(ctx)
		c.pruneSessions(ctx, c.config())
	}

	pass()
	assert.ElementsMatch(t, []string{"exit.json", "journal.idx", "journal.ndjson", "spec.json"}, dirFiles(t, c.root.SessionDir(old.ID)))
	for _, id := range []string{oldLive.ID, open.ID, young.ID, "js-s-noticket"} {
		assert.Len(t, dirFiles(t, c.root.SessionDir(id)), 8, "%s is kept whole", id)
	}

	// The live host stops: it is dead and old, so it goes on the next pass.
	c.hostAlive = func(string) bool { return false }
	pass()
	assert.Len(t, dirFiles(t, c.root.SessionDir(oldLive.ID)), 4)
	assert.Len(t, dirFiles(t, c.root.SessionDir(young.ID)), 8)

	// The young one ages past the limit.
	clk.advance(8 * 24 * time.Hour)
	pass()
	assert.Len(t, dirFiles(t, c.root.SessionDir(young.ID)), 4)
	assert.Len(t, dirFiles(t, c.root.SessionDir(open.ID)), 8, "an open ticket is never pruned")
	assert.Len(t, dirFiles(t, c.root.SessionDir("js-s-noticket")), 8, "no ticket, no prune")
}

// TestPruneSessionsOffByDefault: without sessions.prune_after nothing is
// removed, however old the session.
func TestPruneSessionsOffByDefault(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, clk, _ := offTickController(t, quietYAML, &log)
	ctx := t.Context()
	s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	pruneFixture(t, c, s.ID)
	_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
	require.NoError(t, err)
	clk.advance(400 * 24 * time.Hour)
	c.hostAlive = func(string) bool { return false }

	c.scanSessions(ctx)
	c.pruneSessions(ctx, c.config())
	assert.Len(t, dirFiles(t, c.root.SessionDir(s.ID)), 8)
}

// TestPruneSessionsReopened: a closed session that is reopened after it was
// found dead is no longer a candidate.
func TestPruneSessionsReopened(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, clk, _ := offTickController(t, pruneYAML, &log)
	ctx := t.Context()
	s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	pruneFixture(t, c, s.ID)
	_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
	require.NoError(t, err)
	c.hostAlive = func(string) bool { return false }
	c.scanSessions(ctx)
	require.True(t, c.isDead(s.ID))

	_, err = store.Reopen(ctx, c.store, "controller", s.ID)
	require.NoError(t, err)
	clk.advance(30 * 24 * time.Hour)
	c.pruneSessions(ctx, c.config()) // before the next scan: the ticket is read again
	assert.Len(t, dirFiles(t, c.root.SessionDir(s.ID)), 8, "reopened: kept")
	c.scanSessions(ctx)
	assert.False(t, c.isDead(s.ID))
	c.pruneSessions(ctx, c.config())
	assert.Len(t, dirFiles(t, c.root.SessionDir(s.ID)), 8, "reopened: kept")
}

// detachedHostDir writes a spec for a fake-agent host in a fresh session
// dir. The test binary is the agent (fake-agent in TestMain) and, through
// acphost.MaybeChild in TestMain, the detached host.
func detachedHostDir(t *testing.T) string {
	t.Helper()
	// Short: the host's acp.sock must fit the unix socket path limit.
	base, err := os.MkdirTemp("", "jsh")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	dir := filepath.Join(base, "s")
	require.NoError(t, os.Mkdir(dir, 0o700))
	require.NoError(t, host.WriteSpec(dir, host.Spec{
		Protocol: host.Protocol, Session: "js-s1", Command: os.Args[0], Args: []string{"fake-agent"},
		Dir: base, LeaseMS: time.Minute.Milliseconds(),
	}))
	return dir
}

// TestDetachedHostSpawnStop (#904): a host started through
// acphost.StartDetached records itself in supervisor.pid, its agent
// answers, and stopHost stops it through proc's Stop and Wait, leaving
// the agent's exit recorded.
func TestDetachedHostSpawnStop(t *testing.T) {
	t.Parallel()
	c, _ := rulesController(t, rulesBase)
	dir := detachedHostDir(t)
	require.NoError(t, os.WriteFile(filepath.Join(dir, host.ExitFile), []byte(`{"reason":"old"}`), 0o600))

	d, err := c.startDetachedHost("js-s1", dir)
	require.NoError(t, err)
	t.Cleanup(func() { session.StopDetached(dir, time.Second) })
	assert.Equal(t, d.Pid, session.HostPid(dir), "host pid from supervisor.pid")
	assert.True(t, session.HostAlive(dir))
	_, ok := host.ReadExit(dir)
	assert.False(t, ok, "the previous exit.json is gone")

	nc, _, wel, err := host.Connect(t.Context(), dir)
	require.NoError(t, err, "the agent connects")
	_ = nc.Close()
	assert.Equal(t, d.Pid, wel.Pid)
	assert.Positive(t, wel.AgentPid)

	c.stopHost(dir)
	assert.False(t, session.HostAlive(dir), "stopped")
	assert.False(t, d.Running())
	ex, ok := host.ReadExit(dir)
	require.True(t, ok, "the host recorded the agent's exit")
	assert.NotEmpty(t, ex.Reason)
	assert.Equal(t, d.Pid, session.HostPid(dir), "the pid stays readable after the host ends")
}

// TestDetachedHostCgroupFallback: a sessions cgroup that cannot be opened
// does not fail the spawn; the host starts in the caller's cgroup.
func TestDetachedHostCgroupFallback(t *testing.T) {
	t.Parallel()
	c, logs := rulesController(t, rulesBase+"limits:\n  cgroup: {}\n")
	c.cgroupOnce.Do(func() { c.cgroup = sandbox.Delegation{Hosts: filepath.Join(t.TempDir(), "missing")} })
	require.NotEmpty(t, c.hostsCgroup())
	dir := detachedHostDir(t)
	d, err := c.startDetachedHost("js-s1", dir)
	require.NoError(t, err)
	t.Cleanup(func() { session.StopDetached(dir, time.Second) })
	assert.True(t, d.Running())
	assert.Contains(t, logs.b.String(), "session host stays in the controller cgroup")
}

// TestDetachedHostScopeFallback (#992): with the systemd driver and no
// manager to start the scope, the host starts in the caller's cgroup.
func TestDetachedHostScopeFallback(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root uses the system manager")
	}
	// No manager socket there: the scope start fails before the host.
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	c, logs := rulesController(t, rulesBase+"limits:\n  cgroup_driver: systemd\n")
	dir := detachedHostDir(t)
	d, err := c.startDetachedHost("js-s1", dir)
	require.NoError(t, err)
	t.Cleanup(func() { session.StopDetached(dir, time.Second) })
	assert.True(t, d.Running())
	assert.Contains(t, logs.b.String(), "session host stays in the controller cgroup")
}

// TestStopHostKills (#904): a host that ignores SIGTERM is killed once
// the wait runs out.
func TestStopHostKills(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	holder := exec.Command(os.Args[0], "hold-lock", dir)
	holder.Env = append(os.Environ(), "HOLD_LOCK_IGNORE_TERM=1")
	out, err := holder.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, holder.Start())
	exited := make(chan error, 1)
	line, _ := bufio.NewReader(out).ReadString('\n')
	go func() { exited <- holder.Wait() }()
	t.Cleanup(func() { _ = holder.Process.Kill() })
	require.Equal(t, "ready\n", line)
	require.True(t, session.HostAlive(dir))

	require.True(t, session.StopDetached(dir, 100*time.Millisecond), "a host was running")
	select {
	case err := <-exited:
		require.Error(t, err)
		assert.True(t, strings.Contains(err.Error(), "killed"), "SIGKILL ended it: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("host not killed")
	}
	assert.False(t, session.HostAlive(dir))
	assert.False(t, session.StopDetached(dir, time.Second), "nothing left to stop")
}

// TestNoSupervisorPid (#918): a session dir with no supervisor.pid has no
// host, even with the old host.pid file (acphost v0.20 dropped it).
func TestNoSupervisorPid(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	assert.False(t, session.HostAlive(dir))
	assert.Zero(t, session.HostPid(dir))
	assert.False(t, session.StopDetached(dir, time.Second))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "host.pid"), []byte("4242\n"), 0o600))
	assert.Zero(t, session.HostPid(dir))
	assert.False(t, session.HostAlive(dir))
	assert.False(t, session.StopDetached(dir, time.Second))
}
