package control

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/cgroup"
	"github.com/gfx-labs/acphost/pkg/sandbox"
	"github.com/gfx-labs/acphost/pkg/userns"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	isolation "github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func TestNoteChangeWakes(t *testing.T) {
	t.Parallel()
	newCtrl := func() *Controller {
		return &Controller{super: sessionmanager.NewSupervisor()}
	}

	open := domain.Ticket{Kind: domain.KindTask, Status: domain.StatusOpen, Pool: "dev"}
	for _, tc := range []struct {
		name string
		op   string
		t    domain.Ticket
		wake bool
	}{
		{"create", "create", open, true},
		{"release", "release", open, true},
		{"lease expired", "lease_expired", open, true},
		{"reopen", "reopen", open, true},
		{"update of open ticket", "update", open, true},
		{"label", "label_add", open, false},
		{"claim", "claim", domain.Ticket{Kind: domain.KindTask, Status: domain.StatusInProgress, Pool: "dev"}, false},
		{"open ticket with no pool", "create", domain.Ticket{Kind: domain.KindTask, Status: domain.StatusOpen}, false},
		{"session create", "create", domain.Ticket{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: "dev"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCtrl()
			ch := c.sched.ReadyChan("dev")
			c.noteChange(store.HistoryEntry{Op: tc.op}, &tc.t)
			select {
			case <-ch:
				assert.True(t, tc.wake, "woke")
			default:
				assert.False(t, tc.wake, "did not wake")
			}
		})
	}

	// A close can ready a dependent in any pool.
	c := newCtrl()
	other := c.sched.ReadyChan("other")
	c.noteChange(store.HistoryEntry{Op: "close"}, &domain.Ticket{Kind: domain.KindTask, Status: domain.StatusClosed, Pool: "dev"})
	select {
	case <-other:
	default:
		t.Fatal("close did not wake other pool")
	}

	// A message to a pool wakes it.
	c = newCtrl()
	ch := c.sched.ReadyChan("dev")
	c.noteChange(store.HistoryEntry{Op: "create"}, &domain.Ticket{Kind: domain.KindMessage, Fields: []byte(`{"to":"pool:dev"}`)})
	select {
	case <-ch:
	default:
		t.Fatal("pool message did not wake pool")
	}
}

func newSandboxController(t *testing.T, yamlBody string) (*Controller, string) {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteText(t, filepath.Join(dir, config.FileName), yamlBody)
	root := config.Root{Dir: dir}
	c := fixtureController(t, root, loadConfig(t, root), nil, nil)
	c.cgroups = isolation.Cgroups{Log: c.log}
	return c, dir
}

func TestPoolSandboxOverlay(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	base, top := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, filepath.Join(base, "f"), []byte("agent"), 0o644)
	testutil.WriteFile(t, filepath.Join(base, "only-base"), []byte("b"), 0o644)
	testutil.WriteFile(t, filepath.Join(top, "f"), []byte("pool"), 0o644)
	c, dir := newSandboxController(t, `projects:
  js: {}
agents:
  a: {command: /bin/sh, sandbox: {backend: bubblewrap, overlay: {"~/.agents": {layers: [`+base+`], mode: ro}}}}
pools:
  g:
    agent: a
    dir: /tmp
    sandbox:
      ro: [/nix/store, /etc, /run/current-system, /bin, /usr/bin, /lib, /lib64, /usr/lib, /usr/lib64]
      overlay: {"~/.agents": {layers: [`+top+`], mode: tmp}}
`)
	s, err := c.poolSandbox("g", dir, "/bin/sh", "/tmp", "")
	require.NoError(t, err)
	require.Len(t, s.Overlay, 1)
	assert.Equal(t, filepath.Join(h, ".agents"), s.Overlay[0].Dst)
	assert.Equal(t, []string{base, top}, s.Overlay[0].Layers)
	assert.Equal(t, "tmp", s.Overlay[0].Mode)

	if err := exec.Command("bwrap", "--ro-bind", "/", "/", "--unshare-pid", "--dev", "/dev", "--proc", "/proc", "--", "true").Run(); err != nil {
		t.Skipf("bwrap does not work here: %v", err)
	}
	t.Chdir(t.TempDir())
	target := filepath.Join(h, ".agents")
	argv, err := sandbox.Args(*s, "/bin/sh", []string{"-c", "read a < " + target + "/f; read b < " + target + "/only-base; echo $a$b; echo x > " + target + "/new"}, "/tmp")
	require.NoError(t, err)
	out, err := exec.Command(argv[0], argv[1:]...).CombinedOutput()
	require.NoError(t, err, "%s\n%s", out, strings.Join(argv, " "))
	assert.Equal(t, "poolb", strings.TrimSpace(string(out)))
	for _, d := range []string{base, top} {
		assert.NoFileExists(t, filepath.Join(d, "new"))
	}

	require.NoError(t, os.RemoveAll(top))
	_, err = c.poolSandbox("g", dir, "/bin/sh", "/tmp", "")
	require.ErrorContains(t, err, "missing")
	assert.True(t, host.Permanent(err))
}

func TestPoolSandboxDNS(t *testing.T) {
	c, dir := newSandboxController(t, `projects:
  js: {}
agents:
  a: {command: /bin/true}
pools:
  dns:
    agent: a
    dir: /tmp
    sandbox:
      backend: bubblewrap
      network: pasta
      deny: [10.0.0.0/8]
      dns: {forward: 169.254.1.1, host: 127.0.0.53}
      resolv_conf: /etc/hosts
  plain: {agent: a, dir: /tmp, sandbox: {backend: bubblewrap, network: pasta}}
`)
	s, err := c.poolSandbox("dns", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	require.NotNil(t, s.DNS)
	assert.Equal(t, "169.254.1.1", s.DNS.Forward)
	assert.Equal(t, "127.0.0.53", s.DNS.Host)
	assert.Equal(t, "/etc/hosts", s.ResolvConf)
	assert.NotEqual(t, isolation.Key(c.config(), "dns"), isolation.Key(c.config(), "plain"))

	p, err := c.poolSandbox("plain", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	assert.Nil(t, p.DNS)
	assert.Empty(t, p.ResolvConf)
}

func TestPoolSandboxGuidance(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	require.NoError(t, os.MkdirAll(filepath.Join(h, ".agents"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(h, ".jcode"), 0o755))
	testutil.WriteFile(t, filepath.Join(h, ".jcode", "prompt-overlay.md"), []byte("x"), 0o644)
	c, dir := newSandboxController(t, `projects:
  js: {}
agents:
  a: {command: /bin/true, credentials: ["~/.jcode/auth.json"]}
pools:
  g:
    agent: a
    dir: /tmp
    sandbox:
      backend: bubblewrap
      rw: ["~/.jcode"]
      guidance: ["~/.agents", "~/.jcode/prompt-overlay.md", "~/.missing"]
  plain: {agent: a, dir: /tmp, sandbox: {backend: bubblewrap, rw: ["~/.jcode"]}}
  creds: {agent: a, dir: /tmp, sandbox: {backend: bubblewrap, guidance: ["~/.jcode"]}}
  same: {agent: a, dir: /tmp, sandbox: {backend: bubblewrap, rw: ["~/.agents"], guidance: ["~/.agents"]}}
`)
	home := t.TempDir()
	s, err := c.poolSandbox("g", dir, "/bin/true", "/tmp", home)
	require.NoError(t, err)
	for _, p := range []string{".agents", ".jcode/prompt-overlay.md", ".missing"} {
		assert.Contains(t, s.RO, sandbox.Mount{Src: filepath.Join(h, p), SkipMissing: true})
	}
	assert.Contains(t, s.RW, sandbox.Mount{Src: filepath.Join(home, ".jcode"), Dst: filepath.Join(h, ".jcode")})
	assert.NotEqual(t, isolation.Key(c.config(), "g"), isolation.Key(c.config(), "plain"))

	_, err = c.poolSandbox("creds", dir, "/bin/true", "/tmp", home)
	require.ErrorContains(t, err, "credentials")
	_, err = c.poolSandbox("same", dir, "/bin/true", "/tmp", home)
	require.ErrorContains(t, err, "also an rw path")

	if _, err := exec.LookPath("bwrap"); err != nil {
		t.Skip("bwrap not on PATH: argv order not checked")
	}
	argv, err := sandbox.Args(*s, "/bin/true", nil, "/tmp")
	require.NoError(t, err)
	joined := strings.Join(argv, " ")
	rw := strings.Index(joined, "--bind "+filepath.Join(home, ".jcode")+" ")
	ro := strings.Index(joined, "--ro-bind "+filepath.Join(h, ".jcode", "prompt-overlay.md"))
	require.GreaterOrEqual(t, rw, 0, joined)
	require.GreaterOrEqual(t, ro, rw, joined)
	assert.NotContains(t, joined, filepath.Join(h, ".jcode", "auth.json"))
	assert.NotContains(t, joined, "--ro-bind "+filepath.Join(h, ".missing"))
}

func TestApplyIsolationNoDelegation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, _ := newSandboxController(t, fmt.Sprintf(`projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plain: {agent: fake, dir: %[1]q}
  limited: {agent: fake, dir: %[1]q, isolation: {limits: {memory: 1G}}}
  mapped: {agent: fake, dir: %[1]q, isolation: {user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["0"]}}}
`, dir))
	c.cgroups.Setup = func() isolation.Delegation { return isolation.Delegation{Err: os.ErrPermission} }

	var s host.Spec
	require.NoError(t, c.applyIsolation(&s, "plain"))
	assert.Nil(t, s.User)
	assert.Nil(t, s.Cgroup)
	assert.Empty(t, c.isolationKey("plain"))

	err := c.applyIsolation(&s, "limited")
	require.Error(t, err)
	assert.True(t, host.Permanent(err))
	assert.Contains(t, err.Error(), "no delegated cgroup")

	s = host.Spec{}
	require.NoError(t, c.applyIsolation(&s, "mapped"))
	require.NotNil(t, s.User)
	assert.Equal(t, userns.User{UID: 1000, GID: 1000, MapUID: 100000, MapGID: 100000, Groups: []int{0}}, *s.User)
	assert.NotEmpty(t, c.isolationKey("mapped"))
}

func TestPoolCgroupSystemd(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, _ := newSandboxController(t, fmt.Sprintf(`projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plain: {agent: fake, dir: %[1]q}
  limited: {agent: fake, dir: %[1]q, isolation: {limits: {memory: 1G, cpu: "2"}}}
limits:
  cgroup_driver: systemd
`, dir))
	c.cgroups.Setup = func() isolation.Delegation {
		t.Fatal("systemd must not touch the delegated cgroup")
		return isolation.Delegation{}
	}
	c.cgroups.Start(c.config())

	var s host.Spec
	require.NoError(t, c.applyIsolation(&s, "limited"))
	require.NotNil(t, s.Cgroup)
	assert.Equal(t, cgroup.Cgroup{
		Driver: cgroup.DriverSystemd, Parent: config.DefaultSessionsSlice,
		CPUMax: "200000 100000", MemoryMax: "1073741824", SwapMax: "0",
	}, *s.Cgroup)
	assert.Contains(t, c.isolationKey("limited"), "JOBSHOP_ISOLATION_SCOPE="+config.DefaultSessionsSlice)

	s = host.Spec{}
	require.NoError(t, c.applyIsolation(&s, "plain"))
	assert.Nil(t, s.Cgroup)
	assert.Empty(t, c.isolationKey("plain"))

	cfg := *c.config()
	cfg.Limits.Cgroup = &config.HostCgroup{}
	installConfig(t, c, &cfg)
	c.cgroups.Tune(c.config().Limits)
	require.NoError(t, c.applyIsolation(&s, "plain"))
	assert.Equal(t, &cgroup.Cgroup{Driver: cgroup.DriverSystemd, Parent: config.DefaultSessionsSlice}, s.Cgroup)

	spec, ok := c.preflightSpec(c.config(), "limited")
	require.True(t, ok)
	assert.Equal(t, cgroup.DriverSystemd, spec.Cgroup.Driver)
}

func TestPreflightPerSessionRange(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c, _ := newSandboxController(t, fmt.Sprintf(`projects:
  js: {}
agents:
  fake: {command: /bin/false}
isolation_profiles:
  wide:
    user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["100"], per_session: {range: 8}}
defaults:
  isolation_by_label:
    - labels: ["tier:rule-bad"]
      user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["100"], per_session: {range: 8}}
    - labels: ["tier:rule-ok"]
      user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["100"], per_session: {range: 4}}
    - labels: ["tier:profile-bad"]
      profiles: [wide]
pools:
  rule-bad: {agent: fake, dir: %[1]q, labels: ["tier:rule-bad"]}
  rule-ok: {agent: fake, dir: %[1]q, labels: ["tier:rule-ok"]}
  profile-bad: {agent: fake, dir: %[1]q, labels: ["tier:profile-bad"]}
  plain: {agent: fake, dir: %[1]q}
`, dir))
	subids := []userns.Range{{Start: 100000, Count: 4}}
	c.opt.Preflight = func(s host.Spec, _ ...host.PreflightOption) (host.PreflightReport, error) {
		var rep host.PreflightReport
		if u := s.User; u != nil {
			err := userns.CheckSpan("uid", "/etc/subuid", u.MapUID, max(u.MapCount, 1), subids)
			ck := host.PreflightCheck{Name: "user.subuid", OK: err == nil}
			if err != nil {
				ck.Reason = err.Error()
			}
			rep.Checks = append(rep.Checks, ck)
		}
		return rep, nil
	}

	failed := c.preflightFailures(t.Context(), c.config())
	for _, pool := range []string{"rule-bad", "profile-bad"} {
		require.Contains(t, failed, pool)
		assert.Contains(t, failed[pool], "100000..100007")
		assert.Contains(t, failed[pool], "/etc/subuid")
	}
	assert.NotContains(t, failed, "rule-ok", fmt.Sprint(failed))
	assert.NotContains(t, failed, "plain")
}

func TestResourceWaitSignalAndAttention(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clk, _ := newIngestController(t, nil)
	require.NoError(t, c.store.SetResources(ctx, domain.ResourceConfig{Caps: map[string]int{"emu": 1}}))

	run := storetest.CreateRun(t, c.store, "w", "", nil)
	step := func(title string) domain.Ticket {
		return mkTicket(t, c, store.NewTicket{
			Kind: domain.KindStep, Title: title, Pool: "dev", ParentID: run.ID,
			Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"` + title + `","retries":3,"resources":["emu"]}`),
		})
	}
	a, b := step("a"), step("b")
	mustClaim(t, c, a.ID, "s1")

	cfg := *c.config()
	cfg.Attention = config.Attention{ResourceWait: "30m"}
	installConfig(t, c, &cfg)

	found, err := c.signalResourceWait(ctx, clk.now(), 30*time.Minute)
	require.NoError(t, err)
	assert.Empty(t, found)
	items, err := c.resourceAttention(ctx, c.config())
	require.NoError(t, err)
	assert.Empty(t, items)

	clk.advance(time.Hour)
	found, err = c.signalResourceWait(ctx, clk.now(), 30*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, []triggers.Finding{{Signal: config.SignalResourceWait, Subject: b.ID, Detail: "waiting on emu, 0 ahead (1/1 held) for 1h0m0s"}}, found)
	items, err = c.resourceAttention(ctx, c.config())
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, rpc.AttentionResource, items[0].Kind)
	assert.Equal(t, b.ID, items[0].ID)
	assert.Contains(t, items[0].Title, "waiting on emu")
}
