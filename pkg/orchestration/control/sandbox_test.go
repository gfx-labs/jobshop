package control_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testSystemRO is the host system mounts these tests' configs set, as a
// host's config would (#625): the code adds none.
const testSystemRO = "[/nix/store, /etc, /run/current-system, /bin, /usr/bin, /lib, /lib64, /usr/lib, /usr/lib64, /run/systemd/resolve, /run/nscd]"

// bwrapWorks skips the test unless unprivileged bwrap runs here.
func bwrapWorks(t *testing.T) {
	t.Helper()
	if err := exec.Command("bwrap", "--ro-bind", "/", "/", "--unshare-pid", "--dev", "/dev", "--proc", "/proc", "--", "true").Run(); err != nil {
		t.Skipf("bwrap does not work here: %v", err)
	}
}

// TestSandboxedSession runs the fake agent under bubblewrap (#262): it
// writes its probe results, which show it cannot read admin.sock,
// jobshop.db or another session's dir, can write its own dir, and
// still closes its ticket over cli.sock.
func TestSandboxedSession(t *testing.T) {
	bwrapWorks(t)
	t.Parallel()
	root := newConfig().root(t)
	other := filepath.Join(root.Dir, "sessions", "js-other")
	require.NoError(t, os.MkdirAll(other, 0o700))
	testutil.WriteText(t, filepath.Join(other, "secret"), "x")
	work := filepath.Join(root.Dir, "work")
	require.NoError(t, os.MkdirAll(work, 0o700))
	// The test binary (host and agent) lives in a temp dir that the
	// sandbox must see; it is bound through the agent command's dir.
	newConfig().
		agentEnv("SANDBOX_PROBE", root.Dir+"|"+other).
		fakePool("dev", fmt.Sprintf("dir: %q\nsandbox: {backend: bubblewrap, ro: %s}", work, testSystemRO)).
		write(t, root)
	c := startPoolReal(t, root)
	admin := c.Admin

	task := createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	var endedWhy string
	c.PassEventually(func() bool {
		var got []domain.Ticket
		err := admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Status: domain.StatusClosed, Kind: domain.KindTask}, &got)
		if err == nil && len(got) == 1 && got[0].ID == task.ID {
			return true
		}
		// A session that failed to spawn or ended fails the test now,
		// with its reason, instead of waiting out the timeout (#359).
		var ended []domain.Ticket
		if admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Status: domain.StatusClosed, Kind: domain.KindSession}, &ended) == nil && len(ended) > 0 {
			var res rpc.SessionSandboxResult
			_ = admin.Call(t.Context(), rpc.MethodSessionSandbox, rpc.SessionSandboxParams{ID: ended[0].ID}, &res)
			endedWhy = fmt.Sprintf("session %s ended %q before the ticket closed: %s", ended[0].ID, ended[0].Resolution, res.Error)
			// host.log holds the agent's stderr: why it exited (#623).
			if b, err := os.ReadFile(filepath.Join(root.SessionDir(ended[0].ID), host.LogFile)); err == nil {
				endedWhy += "\nhost.log:\n" + string(b)
			}
			return true
		}
		return false
	}, "ticket closed over cli.sock from inside the sandbox")
	require.Empty(t, endedWhy)

	b, err := os.ReadFile(filepath.Join(work, "probe"))
	require.NoError(t, err)
	probe := string(b)
	assert.Contains(t, probe, "admin.sock: hidden")
	assert.Contains(t, probe, "jobshop.db: hidden")
	assert.Contains(t, probe, "other: hidden")
	assert.Contains(t, probe, "pid: 2")

	sessions := sessionTickets(t, admin)
	require.NotEmpty(t, sessions)
	var res rpc.SessionSandboxResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionSandbox, rpc.SessionSandboxParams{ID: sessions[0].ID}, &res))
	require.NotNil(t, res.Sandbox)
	assert.Contains(t, strings.Join(res.Argv, " "), "--bind "+work+" "+work)
	assert.Empty(t, res.Error)
}

// sandboxProbe records what the agent can see, for TestSandboxedSession.
// SANDBOX_PROBE is "<root>|<other session dir>".
func sandboxProbe() {
	spec := os.Getenv("SANDBOX_PROBE")
	if spec == "" {
		return
	}
	root, other, _ := strings.Cut(spec, "|")
	var out strings.Builder
	seen := func(name, p string) {
		if _, err := os.Stat(p); err != nil {
			fmt.Fprintf(&out, "%s: hidden\n", name)
		} else {
			fmt.Fprintf(&out, "%s: visible\n", name)
		}
	}
	seen("admin.sock", filepath.Join(root, "admin.sock"))
	seen("jobshop.db", filepath.Join(root, "jobshop.db"))
	seen("other", filepath.Join(other, "secret"))
	fmt.Fprintf(&out, "pid: %d\n", os.Getpid())
	_ = os.WriteFile("probe", []byte(out.String()), 0o600)
}

// TestShellProbeQuarantines: a host env whose PATH lacks a probed command
// fails the spawn naming it, quarantines the pool with an attention item,
// and leaves the ticket ready for the next session (JOB-67).
func TestShellProbeQuarantines(t *testing.T) {
	t.Parallel()
	root := newConfig().fakePool("dev", "").root(t)
	c := startPool(t, root, control.Options{ShellProbe: []string{"sh", "no-such-tool-67"}})
	admin := c.Admin
	task := createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	var st rpc.PoolStatusResult
	c.PassEventually(func() bool {
		require.NoError(t, admin.Call(t.Context(), rpc.MethodPoolList, nil, &st))
		return st.Quarantined["dev"] != ""
	}, "pool quarantined")
	assert.Contains(t, st.Quarantined["dev"], "agent shell probe: missing no-such-tool-67")
	assert.NotContains(t, st.Quarantined["dev"], "missing sh")

	var got struct {
		Ticket domain.Ticket `json:"ticket"`
	}
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: task.ID}, &got))
	assert.Equal(t, domain.StatusOpen, got.Ticket.Status, "no attempt burned")
	assert.Empty(t, got.Ticket.Holder)

	var res rpc.AttentionResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodAttention, nil, &res))
	found := false
	for _, it := range res.Items {
		if strings.Contains(it.Title, "no-such-tool-67") {
			found = true
		}
	}
	assert.True(t, found, "attention shows the probe failure: %+v", res.Items)
}

// TestCommandStepFindsJobshop: a command step runs `jobshop version` and
// "$JOBSHOP_BIN" version with a controller PATH that has no jobshop on
// it (#669). The controller's binary is a symlink named jobshop to the
// test binary, which answers `version` (TestMain).
func TestCommandStepFindsJobshop(t *testing.T) {
	sh, err := exec.LookPath("sh")
	require.NoError(t, err)
	// PATH for the controller: only sh's dir, with no jobshop in it.
	t.Setenv("PATH", filepath.Dir(sh))

	root := newConfig().pack("pack.cue").selfAgent().idlePool("dev", "").root(t)
	dir := root.Dir
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	exe := filepath.Join(bin, "jobshop")
	require.NoError(t, os.Symlink(os.Args[0], exe))
	pack := filepath.Join(dir, "pk")
	require.NoError(t, os.MkdirAll(pack, 0o750))
	testutil.WriteText(t, filepath.Join(dir, packpkg.FileName), `packs: pk: {
	path:   "pk"
	prefix: ""
	vars: {}
	workflows: {
		ver: {
			vars: ["issue"]
			steps: [
				{
					id:   "v"
					type: "command"
					pool: "dev"
					run:  "jobshop version && \"$JOBSHOP_BIN\" version"
				},
			]
		}
	}
}
`)

	clk := clock.NewFake(time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC))
	c := controltest.StartWith(t, root, controltest.WithClock(clk), controltest.WithHostExe(exe))
	r := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "ver", Vars: map[string]string{"issue": "1"}})
	c.PassUntil(func() bool {
		return showRun(t, c.Admin, r.Run.ID).Steps[0].Status == domain.StatusClosed
	}, "step done")
	f := stepFields(t, showRun(t, c.Admin, r.Run.ID).Steps[0])
	require.Equal(t, "ok", f.Result, f.Output)
	assert.Equal(t, 2, strings.Count(f.Output, "jobshop test-version"), f.Output)
}
