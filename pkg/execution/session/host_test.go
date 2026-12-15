package session_test

import (
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
)

// TestHostInheritedEnvKeepsTools: a respawned host gets the controller's
// PATH and GH_TOKEN; only per-start systemd variables are dropped (#244).
func TestHostInheritedEnvKeepsTools(t *testing.T) {
	t.Setenv("PATH", "/nix/store/x-gh/bin")
	t.Setenv("GH_TOKEN", "tok")
	t.Setenv("INVOCATION_ID", "abc")
	env := session.InheritedEnv()
	assert.True(t, slices.Contains(env, "PATH=/nix/store/x-gh/bin"))
	assert.True(t, slices.Contains(env, "GH_TOKEN=tok"))
	assert.False(t, slices.Contains(env, "INVOCATION_ID=abc"))
}

// TestNoSupervisorPid (#918): a session dir with no supervisor.pid has no
// host, even with the old host.pid file (acphost v0.20 dropped it).
func TestNoSupervisorPid(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	assert.False(t, session.HostAlive(dir))
	assert.Zero(t, session.HostPid(dir))
	assert.False(t, session.StopDetached(dir, time.Second))
	testutil.WriteText(t, filepath.Join(dir, "host.pid"), "4242\n")
	assert.Zero(t, session.HostPid(dir))
	assert.False(t, session.HostAlive(dir))
	assert.False(t, session.StopDetached(dir, time.Second))
}
