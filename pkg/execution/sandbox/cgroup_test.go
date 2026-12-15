package sandbox

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gfx-labs/acphost/pkg/cgroup"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// TestSetupCgroupAt runs the setup on a plain directory standing in for
// the delegated cgroup: leaf and sessions children are made, the pid is
// written to the leaf, and controllers are enabled on both levels.
func TestSetupCgroupAt(t *testing.T) {
	own := t.TempDir()
	testutil.WriteText(t, filepath.Join(own, "cgroup.procs"), "42\n")
	info := cgroup.DelegatedInfo{Path: own, Writable: true, Controllers: []string{"cpu", "io", "memory", "pids"}}
	cg := SetupAt(info, 7)
	require.NoError(t, cg.Err)
	assert.Equal(t, filepath.Join(own, "sessions"), cg.Sessions)
	assert.Equal(t, filepath.Join(own, "sessions", "hosts"), cg.Hosts)
	b, err := os.ReadFile(filepath.Join(own, "controller", "cgroup.procs"))
	require.NoError(t, err)
	assert.Equal(t, "7", string(b), "the controller moved into its leaf")
	for _, d := range []string{own, cg.Sessions} {
		b, err := os.ReadFile(filepath.Join(d, "cgroup.subtree_control"))
		require.NoError(t, err)
		assert.Equal(t, "+cpu +memory +pids", string(b))
	}

	// Restarted inside the leaf: the delegated root is its parent.
	again := SetupAt(cgroup.DelegatedInfo{Path: filepath.Join(own, "controller"), Writable: true, Controllers: info.Controllers}, 8)
	require.NoError(t, again.Err)
	assert.Equal(t, cg.Sessions, again.Sessions)

	// Started by systemd in the leaf (DelegateSubgroup=controller, JOB-21)
	// before anything is enabled: the leaf lists no controllers, the
	// parent's are what count.
	fresh := t.TempDir()
	testutil.WriteText(t, filepath.Join(fresh, "cgroup.controllers"), "cpu io memory pids\n")
	require.NoError(t, os.Mkdir(filepath.Join(fresh, "controller"), 0o755))
	sub := SetupAt(cgroup.DelegatedInfo{Path: filepath.Join(fresh, "controller"), Writable: true}, 9)
	require.NoError(t, sub.Err)
	assert.Equal(t, filepath.Join(fresh, "sessions"), sub.Sessions)

	assert.ErrorContains(t, SetupAt(cgroup.DelegatedInfo{Path: own}, 7).Err, "not delegated")
	assert.ErrorContains(t, SetupAt(cgroup.DelegatedInfo{Path: own, Writable: true, Controllers: []string{"cpu"}}, 7).Err, "memory")
}

func TestCgroupFor(t *testing.T) {
	hc, err := For(config.CgroupLimits{CPU: "4", Memory: "8G", MemoryHigh: "6G", Pids: 4096}, "/sys/fs/cgroup/x/sessions")
	require.NoError(t, err)
	assert.Equal(t, cgroup.Cgroup{
		Parent: "/sys/fs/cgroup/x/sessions", CPUMax: "400000 100000",
		MemoryMax: "8589934592", MemoryHigh: "6442450944", SwapMax: "0", PidsMax: 4096,
	}, *hc)
	hc, err = For(config.CgroupLimits{Memory: "1G", Swap: "max"}, "/p")
	require.NoError(t, err)
	assert.Equal(t, "max", hc.SwapMax, "an explicit swap is kept")
	hc, err = For(config.CgroupLimits{Pids: 10}, "/p")
	require.NoError(t, err)
	assert.Empty(t, hc.SwapMax, "no memory limit, no swap limit")
}

func TestShareDir(t *testing.T) {
	d := t.TempDir()
	sub := filepath.Join(d, "a")
	require.NoError(t, os.MkdirAll(sub, 0o700))
	testutil.WriteText(t, filepath.Join(sub, "f"), "x")
	gid := os.Getegid()
	require.NoError(t, ShareDir(d, gid, true))
	st, err := os.Stat(sub)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o770)|os.ModeSetgid|os.ModeDir, st.Mode())
	st, err = os.Stat(filepath.Join(sub, "f"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o660), st.Mode())
}

func TestReadCgroupStats(t *testing.T) {
	d := t.TempDir()
	write := func(f, s string) { testutil.WriteText(t, filepath.Join(d, f), s) }
	write("memory.current", "1234\n")
	write("cpu.stat", "usage_usec 99\nuser_usec 50\n")
	write("memory.events", strings.Join([]string{"low 0", "high 3", "max 2", "oom 1", "oom_kill 1"}, "\n"))
	assert.Equal(t, Stats{Memory: 1234, CPUUsec: 99, OOMKills: 1}, ReadStats(d))
	assert.Equal(t, Stats{}, ReadStats(filepath.Join(d, "missing")))
}

func limitedPoolConfig() *config.Config {
	return &config.Config{Pools: map[string]config.Pool{
		"limited": {Isolation: &config.Isolation{Limits: &config.CgroupLimits{Pids: 8}}},
	}}
}

// A reload changes weights and lifts the cap, but must not move new
// controller children as if they were surviving session hosts (JOB-91).
func TestCgroupReload(t *testing.T) {
	own := t.TempDir()
	g := Cgroups{Log: slog.New(slog.DiscardHandler), Setup: func() Delegation {
		d := SetupAt(cgroup.DelegatedInfo{Path: own, Writable: true, Controllers: []string{"cpu", "memory", "pids"}}, os.Getpid())
		require.NoError(t, d.Err)
		return d
	}}
	read := func(rel string) string {
		b, err := os.ReadFile(filepath.Join(own, rel))
		require.NoError(t, err)
		return string(b)
	}
	cfg := limitedPoolConfig()
	g.Start(cfg)
	assert.NoFileExists(t, filepath.Join(own, "sessions/cpu.max"))
	assert.Equal(t, HostPlacement{}, g.HostPlacement(cfg.Limits))
	leaf := filepath.Join(own, "controller/cgroup.procs")
	// A plain file keeps the last write. The controller pid must be skipped.
	pid := os.Getpid()
	testutil.WriteText(t, leaf, fmt.Sprintf("%d\n%d\n%d\n", pid+1, pid+2, pid))
	cfg.Limits.Cgroup = &config.HostCgroup{SessionsCPU: "5"}
	g.Tune(cfg.Limits)
	assert.Equal(t, fmt.Sprint(pid+2), read("sessions/hosts/cgroup.procs"))
	assert.Equal(t, HostPlacement{Cgroup: filepath.Join(own, "sessions/hosts")}, g.HostPlacement(cfg.Limits))
	hc, err := g.Pool(cfg, "limited")
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(own, "sessions"), hc.Parent)
	assert.Equal(t, "1000", read("controller/cpu.weight"))
	assert.Equal(t, "100", read("sessions/cpu.weight"))
	assert.Equal(t, "500000 100000", read("sessions/cpu.max"))

	testutil.WriteText(t, leaf, fmt.Sprint(pid+3))
	cfg.Limits.Cgroup = &config.HostCgroup{SessionsCPUWeight: 50, ControllerCPUWeight: 9000}
	g.Tune(cfg.Limits)
	assert.Equal(t, fmt.Sprint(pid+2), read("sessions/hosts/cgroup.procs"))
	assert.Equal(t, fmt.Sprint(pid+3), read("controller/cgroup.procs"))
	assert.Equal(t, "9000", read("controller/cpu.weight"))
	assert.Equal(t, "50", read("sessions/cpu.weight"))
	assert.Equal(t, "max", read("sessions/cpu.max"), "an unset cap lifts the old one on reload")

	assert.Error(t, TuneAt(t.TempDir(), config.HostCgroup{}), "missing children are reported")
}

func TestHostPlacement(t *testing.T) {
	g := Cgroups{Setup: func() Delegation {
		t.Fatal("no delegation needed")
		return Delegation{}
	}}
	g.Start(&config.Config{})
	assert.Equal(t, HostPlacement{}, g.HostPlacement(config.Limits{}))
	l := config.Limits{CgroupDriver: config.CgroupDriverSystemd}
	assert.Equal(t, HostPlacement{Systemd: true, Slice: config.DefaultSessionsSlice}, g.HostPlacement(l))
	l.SessionsSlice, l.Cgroup = "x.slice", &config.HostCgroup{}
	assert.Equal(t, HostPlacement{Systemd: true, Slice: "x.slice"}, g.HostPlacement(l))
}

func TestCgroupPoolStats(t *testing.T) {
	root := config.Root{Dir: t.TempDir()}
	sessions := t.TempDir()
	g := Cgroups{Log: slog.New(slog.DiscardHandler), Setup: func() Delegation {
		return Delegation{Sessions: sessions}
	}}
	cfg := limitedPoolConfig()
	ids := []string{"one", "two", "missing"}
	_, ok := g.PoolStats(cfg, root, "limited", ids)
	assert.False(t, ok, "metrics must not set up a delegation")
	g.Start(cfg)
	for i, id := range ids[:2] {
		dir := filepath.Join(sessions, id)
		require.NoError(t, os.Mkdir(dir, 0o755))
		testutil.WriteText(t, filepath.Join(dir, "memory.current"), fmt.Sprint(i+1))
	}
	sum, ok := g.PoolStats(cfg, root, "limited", ids)
	require.True(t, ok)
	assert.Equal(t, Stats{Memory: 3}, sum)
	cfg.Limits.CgroupDriver = config.CgroupDriverSystemd
	scope := t.TempDir()
	require.NoError(t, os.MkdirAll(root.SessionDir("one"), 0o755))
	testutil.WriteText(t, filepath.Join(root.SessionDir("one"), "isolation.json"), fmt.Sprintf(`{"cgroup":{"dir":%q}}`, scope))
	testutil.WriteText(t, filepath.Join(scope, "cpu.stat"), "usage_usec 10\n")
	sum, ok = g.PoolStats(cfg, root, "limited", ids)
	require.True(t, ok)
	assert.Equal(t, Stats{CPUUsec: 10}, sum, "use recorded scope, not old cgroupfs paths")
}
