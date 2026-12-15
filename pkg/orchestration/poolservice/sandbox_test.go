package poolservice_test

import (
	"context"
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
	"github.com/gfx-labs/jobshop/pkg/orchestration/poolservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func loadServiceConfig(t *testing.T, yamlBody string) (*config.Config, string) {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteText(t, filepath.Join(dir, config.FileName), yamlBody)
	cfg, err := config.Load(config.Root{Dir: dir})
	require.NoError(t, err)
	return cfg, dir
}

func newSandboxService(t *testing.T, yamlBody string) (*poolservice.Service, *config.Config, *isolation.Cgroups, *isolation.DNSChecks, string) {
	t.Helper()
	cfg, dir := loadServiceConfig(t, yamlBody)
	log := testutil.DiscardLog()
	cgroups := &isolation.Cgroups{Log: log}
	dns := &isolation.DNSChecks{}
	svc := poolservice.New(poolservice.Deps{
		Root:      config.Root{Dir: dir},
		Config:    func() *config.Config { return cfg },
		Log:       log,
		Cgroups:   cgroups,
		DNSChecks: dns,
	}, nil)
	return svc, cfg, cgroups, dns, dir
}

func TestPoolSandboxOverlay(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	base, top := t.TempDir(), t.TempDir()
	testutil.WriteFile(t, filepath.Join(base, "f"), []byte("agent"), 0o644)
	testutil.WriteFile(t, filepath.Join(base, "only-base"), []byte("b"), 0o644)
	testutil.WriteFile(t, filepath.Join(top, "f"), []byte("pool"), 0o644)
	svc, _, _, _, dir := newSandboxService(t, `projects:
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
	s, err := svc.PoolSandbox("g", dir, "/bin/sh", "/tmp", "")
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
	_, err = svc.PoolSandbox("g", dir, "/bin/sh", "/tmp", "")
	require.ErrorContains(t, err, "missing")
	assert.True(t, host.Permanent(err))
}

func TestPoolSandboxDNS(t *testing.T) {
	svc, _, _, dns, dir := newSandboxService(t, `projects:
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
  host: {agent: a, dir: /tmp, sandbox: {backend: bubblewrap, dns_check: example.com}}
`)
	s, err := svc.PoolSandbox("dns", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	require.NotNil(t, s.DNS)
	assert.Equal(t, "169.254.1.1", s.DNS.Forward)
	assert.Equal(t, "127.0.0.53", s.DNS.Host)
	assert.Equal(t, "/etc/hosts", s.ResolvConf)
	assert.NotEqual(t, svc.SandboxKey("dns"), svc.SandboxKey("plain"))

	p, err := svc.PoolSandbox("plain", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	assert.Nil(t, p.DNS)
	assert.Empty(t, p.ResolvConf)

	require.NoError(t, svc.CheckSandboxDNS("dns", s))
	require.NoError(t, svc.CheckSandboxDNS("plain", p))
	h, err := svc.PoolSandbox("host", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	require.NoError(t, svc.CheckSandboxDNS("host", h))
	assert.Zero(t, dns.Len())
}

func TestPoolSandboxGuidance(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	require.NoError(t, os.MkdirAll(filepath.Join(h, ".agents"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(h, ".jcode"), 0o755))
	testutil.WriteFile(t, filepath.Join(h, ".jcode", "prompt-overlay.md"), []byte("x"), 0o644)
	svc, _, _, _, dir := newSandboxService(t, `projects:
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
	s, err := svc.PoolSandbox("g", dir, "/bin/true", "/tmp", home)
	require.NoError(t, err)
	for _, p := range []string{".agents", ".jcode/prompt-overlay.md", ".missing"} {
		assert.Contains(t, s.RO, sandbox.Mount{Src: filepath.Join(h, p), SkipMissing: true})
	}
	assert.Contains(t, s.RW, sandbox.Mount{Src: filepath.Join(home, ".jcode"), Dst: filepath.Join(h, ".jcode")})
	assert.NotEqual(t, svc.SandboxKey("g"), svc.SandboxKey("plain"))

	_, err = svc.PoolSandbox("creds", dir, "/bin/true", "/tmp", home)
	require.ErrorContains(t, err, "credentials")
	_, err = svc.PoolSandbox("same", dir, "/bin/true", "/tmp", home)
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
	svc, _, cgroups, _, _ := newSandboxService(t, fmt.Sprintf(`projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plain: {agent: fake, dir: %[1]q}
  limited: {agent: fake, dir: %[1]q, isolation: {limits: {memory: 1G}}}
  mapped: {agent: fake, dir: %[1]q, isolation: {user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["0"]}}}
`, dir))
	cgroups.Setup = func() isolation.Delegation { return isolation.Delegation{Err: os.ErrPermission} }

	var s host.Spec
	require.NoError(t, svc.ApplyIsolation(&s, "plain"))
	assert.Nil(t, s.User)
	assert.Nil(t, s.Cgroup)
	assert.Empty(t, svc.IsolationKey("plain"))

	err := svc.ApplyIsolation(&s, "limited")
	require.Error(t, err)
	assert.True(t, host.Permanent(err))
	assert.Contains(t, err.Error(), "no delegated cgroup")

	s = host.Spec{}
	require.NoError(t, svc.ApplyIsolation(&s, "mapped"))
	require.NotNil(t, s.User)
	assert.Equal(t, userns.User{UID: 1000, GID: 1000, MapUID: 100000, MapGID: 100000, Groups: []int{0}}, *s.User)
	assert.NotEmpty(t, svc.IsolationKey("mapped"))
}

func TestPoolCgroupSystemd(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	svc, cfg, cgroups, _, _ := newSandboxService(t, fmt.Sprintf(`projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plain: {agent: fake, dir: %[1]q}
  limited: {agent: fake, dir: %[1]q, isolation: {limits: {memory: 1G, cpu: "2"}}}
limits:
  cgroup_driver: systemd
`, dir))
	cgroups.Setup = func() isolation.Delegation {
		t.Fatal("systemd must not touch the delegated cgroup")
		return isolation.Delegation{}
	}
	cgroups.Start(cfg)

	var s host.Spec
	require.NoError(t, svc.ApplyIsolation(&s, "limited"))
	require.NotNil(t, s.Cgroup)
	assert.Equal(t, cgroup.Cgroup{
		Driver: cgroup.DriverSystemd, Parent: config.DefaultSessionsSlice,
		CPUMax: "200000 100000", MemoryMax: "1073741824", SwapMax: "0",
	}, *s.Cgroup)
	assert.Contains(t, svc.IsolationKey("limited"), "JOBSHOP_ISOLATION_SCOPE="+config.DefaultSessionsSlice)

	s = host.Spec{}
	require.NoError(t, svc.ApplyIsolation(&s, "plain"))
	assert.Nil(t, s.Cgroup)
	assert.Empty(t, svc.IsolationKey("plain"))

	cfg.Limits.Cgroup = &config.HostCgroup{}
	cgroups.Tune(cfg.Limits)
	require.NoError(t, svc.ApplyIsolation(&s, "plain"))
	assert.Equal(t, &cgroup.Cgroup{Driver: cgroup.DriverSystemd, Parent: config.DefaultSessionsSlice}, s.Cgroup)

	spec, ok := svc.PreflightSpec(cfg, "limited")
	require.True(t, ok)
	assert.Equal(t, cgroup.DriverSystemd, spec.Cgroup.Driver)
}

func TestPreflightPerSessionRange(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg, rootDir := loadServiceConfig(t, fmt.Sprintf(`projects:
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
	log := testutil.DiscardLog()
	svc := poolservice.New(poolservice.Deps{
		Root:    config.Root{Dir: rootDir},
		Config:  func() *config.Config { return cfg },
		Log:     log,
		Cgroups: &isolation.Cgroups{Log: log},
		Preflight: func(s host.Spec, _ ...host.PreflightOption) (host.PreflightReport, error) {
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
		},
	}, nil)

	failed := svc.PreflightFailures(t.Context(), cfg)
	for _, pool := range []string{"rule-bad", "profile-bad"} {
		require.Contains(t, failed, pool)
		assert.Contains(t, failed[pool], "100000..100007")
		assert.Contains(t, failed[pool], "/etc/subuid")
	}
	assert.NotContains(t, failed, "rule-ok", fmt.Sprint(failed))
	assert.NotContains(t, failed, "plain")
}

type resStore struct{ store.Store }

func (s resStore) Edges(ctx context.Context, id string) ([]domain.Edge, error) {
	return store.Edges(ctx, s.Store, id)
}

func (s resStore) History(ctx context.Context, id string) ([]store.HistoryEntry, error) {
	return store.History(ctx, s.Store, id)
}

func (s resStore) AddLabel(ctx context.Context, id, label string) error {
	return store.AddLabel(ctx, s.Store, "controller", id, label)
}

func (s resStore) Comment(ctx context.Context, id, body string) {
	_, _ = store.AddComment(ctx, s.Store, "controller", id, body)
}

func (s resStore) CreateEscalation(ctx context.Context, nt store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, s.Store, "controller", nt)
}

func (s resStore) LastActivity(ctx context.Context, t domain.Ticket) (time.Time, error) {
	return triggers.LastActivity(ctx, s.Store, t)
}

func (s resStore) LastUnblocked(ctx context.Context, t domain.Ticket, floor time.Time) (time.Time, error) {
	return triggers.LastUnblocked(ctx, s.Store, t, floor)
}

func TestResourceWaitSignalAndAttention(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, clk := sqlitetest.Open(t)
	require.NoError(t, st.SetResources(ctx, domain.ResourceConfig{Caps: map[string]int{"emu": 1}}))

	run := storetest.CreateRun(t, st, "w", "", nil)
	step := func(title string) domain.Ticket {
		return storetest.CreateTicket(t, st, store.NewTicket{
			Kind: domain.KindStep, Title: title, Pool: "dev", ParentID: run.ID,
			Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"` + title + `","retries":3,"resources":["emu"]}`),
		})
	}
	a, b := step("a"), step("b")
	storetest.Claim(t, st, a.ID, "s1")

	cfg := &config.Config{Attention: config.Attention{ResourceWait: "30m"}}
	svc := poolservice.New(poolservice.Deps{
		Config: func() *config.Config { return cfg },
		Now:    clk.Now,
		Log:    testutil.DiscardLog(),
		Store:  resStore{st},
	}, nil)

	found, err := svc.SignalResourceWait(ctx, clk.Now(), 30*time.Minute)
	require.NoError(t, err)
	assert.Empty(t, found)
	items, err := svc.ResourceAttention(ctx, cfg)
	require.NoError(t, err)
	assert.Empty(t, items)

	clk.Advance(time.Hour)
	found, err = svc.SignalResourceWait(ctx, clk.Now(), 30*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, []triggers.Finding{{Signal: config.SignalResourceWait, Subject: b.ID, Detail: "waiting on emu, 0 ahead (1/1 held) for 1h0m0s"}}, found)
	items, err = svc.ResourceAttention(ctx, cfg)
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, rpc.AttentionResource, items[0].Kind)
	assert.Equal(t, b.ID, items[0].ID)
	assert.Contains(t, items[0].Title, "waiting on emu")
}
