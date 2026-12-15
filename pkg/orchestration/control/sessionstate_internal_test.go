package control

import (
	"bufio"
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
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/testutil"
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
	testutil.WriteText(t, filepath.Join(dir, host.ExitFile), `{"reason":"agent exited"}`)
	testutil.WriteText(t, filepath.Join(dir, host.JournalFile), `{"seq":7,"t":1762387200000,"dir":"out"}`+"\n")
	mustClose(t, c, "controller", sess.ID, "done")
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
	testutil.WriteFile(t, filepath.Join(odir, proc.SupervisorPidFile), strconv.AppendInt(nil, int64(os.Getpid()), 10), 0o600)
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
	testutil.WriteText(t, filepath.Join(dir, host.ExitFile), `{"reason":"old"}`)

	d, err := c.sessions().StartDetachedHost("js-s1", dir)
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
	c.cgroups = sandbox.Cgroups{Log: c.log, Setup: func() sandbox.Delegation {
		return sandbox.Delegation{Hosts: filepath.Join(t.TempDir(), "missing")}
	}}
	dir := detachedHostDir(t)
	d, err := c.sessions().StartDetachedHost("js-s1", dir)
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
	d, err := c.sessions().StartDetachedHost("js-s1", dir)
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
