package control

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/cgroup"
	"github.com/gfx-labs/acphost/pkg/sandbox"
	"github.com/gfx-labs/acphost/pkg/userns"
	"github.com/gfx-labs/jobshop/pkg/config"
	isolation "github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPoolSandboxOverlay: agent and pool layers merge onto one target,
// the pool's copy of a conflicting file wins, and a tmp overlay write
// does not reach the layers (JOB-55).
func TestPoolSandboxOverlay(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	base, top := t.TempDir(), t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(base, "f"), []byte("agent"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(base, "only-base"), []byte("b"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(top, "f"), []byte("pool"), 0o644))
	c, _, dir := scanControllerYAML(t, `projects:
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
# %s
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

	// A layer removed after load quarantines the pool at spawn.
	require.NoError(t, os.RemoveAll(top))
	_, err = c.poolSandbox("g", dir, "/bin/sh", "/tmp", "")
	require.ErrorContains(t, err, "missing")
	assert.True(t, host.Permanent(err))
}

// TestPoolSandboxDNS: sandbox dns and resolv_conf reach acphost's Sandbox
// (JOB-20), change the env hash so a reload respawns idle sessions, and
// the DNS check runs only for a pasta pool that names dns_check. The
// pasta lookup itself is acphost's CheckSandboxDNS, tested there.
func TestPoolSandboxDNS(t *testing.T) {
	c, _, dir := scanControllerYAML(t, `projects:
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
# %s
`)
	s, err := c.poolSandbox("dns", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	require.NotNil(t, s.DNS)
	assert.Equal(t, "169.254.1.1", s.DNS.Forward)
	assert.Equal(t, "127.0.0.53", s.DNS.Host)
	assert.Equal(t, "/etc/hosts", s.ResolvConf)
	assert.NotEqual(t, c.sandboxKey("dns"), c.sandboxKey("plain"))

	p, err := c.poolSandbox("plain", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	assert.Nil(t, p.DNS)
	assert.Empty(t, p.ResolvConf)

	// No dns_check, or not pasta: nothing is spawned and nothing fails.
	require.NoError(t, c.checkSandboxDNS("dns", s))
	require.NoError(t, c.checkSandboxDNS("plain", p))
	h, err := c.poolSandbox("host", dir, "/bin/true", "/tmp", "")
	require.NoError(t, err)
	require.NoError(t, c.checkSandboxDNS("host", h))
	assert.Zero(t, c.dnsChecks.Len())
}

// TestPoolSandboxGuidance: sandbox guidance paths are bound read-only at
// the same path, after (over) a mapped user's rw ~/.jcode, change the env
// hash, and a guidance path holding a credentials file or equal to an rw
// path is refused (JOB-51).
func TestPoolSandboxGuidance(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	require.NoError(t, os.MkdirAll(filepath.Join(h, ".agents"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(h, ".jcode"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(h, ".jcode", "prompt-overlay.md"), []byte("x"), 0o644))
	c, _, dir := scanControllerYAML(t, `projects:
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
# %s
`)
	home := t.TempDir()
	s, err := c.poolSandbox("g", dir, "/bin/true", "/tmp", home)
	require.NoError(t, err)
	for _, p := range []string{".agents", ".jcode/prompt-overlay.md", ".missing"} {
		assert.Contains(t, s.RO, sandbox.Mount{Src: filepath.Join(h, p), SkipMissing: true})
	}
	assert.Contains(t, s.RW, sandbox.Mount{Src: filepath.Join(home, ".jcode"), Dst: filepath.Join(h, ".jcode")})
	assert.NotEqual(t, c.sandboxKey("g"), c.sandboxKey("plain"))

	_, err = c.poolSandbox("creds", dir, "/bin/true", "/tmp", home)
	require.ErrorContains(t, err, "credentials")
	_, err = c.poolSandbox("same", dir, "/bin/true", "/tmp", home)
	require.ErrorContains(t, err, "also an rw path")

	// SandboxArgs resolves bwrap on PATH; CI runners have none.
	if _, err := exec.LookPath("bwrap"); err != nil {
		t.Skip("bwrap not on PATH: argv order not checked")
	}

	// bwrap gets the file bind after the rw dir it sits in, and never
	// the controller's auth.json.
	argv, err := sandbox.Args(*s, "/bin/true", nil, "/tmp")
	require.NoError(t, err)
	joined := strings.Join(argv, " ")
	rw := strings.Index(joined, "--bind "+filepath.Join(home, ".jcode")+" ")
	ro := strings.Index(joined, "--ro-bind "+filepath.Join(h, ".jcode", "prompt-overlay.md"))
	require.GreaterOrEqual(t, rw, 0, joined)
	require.Greater(t, ro, rw, joined)
	assert.NotContains(t, joined, filepath.Join(h, ".jcode", "auth.json"))
	assert.NotContains(t, joined, "--ro-bind "+filepath.Join(h, ".missing"))
}

// TestApplyIsolationNoDelegation: a pool with limits and no delegated
// cgroup fails with a permanent error (pool quarantine); a pool without
// isolation gets nothing (#388).
func TestApplyIsolationNoDelegation(t *testing.T) {
	c, _, _ := scanControllerYAML(t, `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plain: {agent: fake, dir: %[1]q}
  limited: {agent: fake, dir: %[1]q, isolation: {limits: {memory: 1G}}}
  mapped: {agent: fake, dir: %[1]q, isolation: {user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["0"]}}}
`)
	c.cgroupOnce.Do(func() {})
	c.cgroup = isolation.Delegation{Err: os.ErrPermission}

	var s host.Spec
	require.NoError(t, c.applyIsolation(&s, "plain"))
	assert.Nil(t, s.User)
	assert.Nil(t, s.Cgroup)
	assert.Empty(t, c.isolationKey("plain"), "no isolation: env hash unchanged")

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

// TestPoolCgroupSystemd (#944): with the systemd driver a limited pool
// gets a scope in the sessions slice and nothing touches the controller's
// cgroup; limits.cgroup alone also gives unlimited pools a scope, so
// their agents count against the slice.
func TestPoolCgroupSystemd(t *testing.T) {
	c, _, _ := scanControllerYAML(t, `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plain: {agent: fake, dir: %[1]q}
  limited: {agent: fake, dir: %[1]q, isolation: {limits: {memory: 1G, cpu: "2"}}}
limits:
  cgroup_driver: systemd
`)
	c.cgroupOnce.Do(func() {})
	c.cgroup = isolation.Delegation{Err: os.ErrPermission}
	cfg := c.config()
	assert.False(t, wantsCgroup(cfg), "no delegated cgroup set up")
	assert.Empty(t, c.hostsCgroup())

	var s host.Spec
	require.NoError(t, c.applyIsolation(&s, "limited"), "no delegation needed")
	require.NotNil(t, s.Cgroup)
	assert.Equal(t, cgroup.Cgroup{
		Driver: cgroup.DriverSystemd, Parent: config.DefaultSessionsSlice,
		CPUMax: "200000 100000", MemoryMax: "1073741824", SwapMax: "0",
	}, *s.Cgroup)
	assert.Contains(t, c.isolationKey("limited"), "JOBSHOP_ISOLATION_SCOPE="+config.DefaultSessionsSlice)

	s = host.Spec{}
	require.NoError(t, c.applyIsolation(&s, "plain"))
	assert.Nil(t, s.Cgroup, "no limits and no limits.cgroup: no scope")
	assert.Empty(t, c.isolationKey("plain"))

	cfg.Limits.Cgroup = &config.HostCgroup{}
	hc, err := c.poolCgroup(cfg, "plain")
	require.NoError(t, err)
	assert.Equal(t, &cgroup.Cgroup{Driver: cgroup.DriverSystemd, Parent: config.DefaultSessionsSlice}, hc)

	spec, ok := c.preflightSpec(cfg, "limited")
	require.True(t, ok)
	assert.Equal(t, cgroup.DriverSystemd, spec.Cgroup.Driver, "preflight runs the systemd checks")
}

// TestHostPlacement (#992): with systemd a session host starts in a scope
// in the sessions slice (InScope), with cgroupfs in the hosts cgroup
// (InCgroup) or the controller's.
func TestHostPlacement(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits string
		setup  isolation.Delegation
		want   session.Placement
	}{
		{"systemd default slice", "limits:\n  cgroup_driver: systemd\n", isolation.Delegation{}, session.Placement{Systemd: true, Slice: config.DefaultSessionsSlice}},
		{"systemd slice", "limits:\n  cgroup_driver: systemd\n  sessions_slice: x.slice\n  cgroup: {}\n", isolation.Delegation{Hosts: "/h"}, session.Placement{Systemd: true, Slice: "x.slice"}},
		{"cgroupfs split", "limits:\n  cgroup: {}\n", isolation.Delegation{Hosts: "/h"}, session.Placement{Cgroup: "/h"}},
		{"cgroupfs no split", "", isolation.Delegation{Hosts: "/h"}, session.Placement{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, _ := scanControllerYAML(t, "projects:\n  js: {}\nagents:\n  fake: {command: /bin/false}\npools:\n  plain: {agent: fake, dir: %[1]q}\n"+tc.limits)
			c.cgroupOnce.Do(func() { c.cgroup = tc.setup })
			assert.Equal(t, tc.want, c.hostPlacement())
		})
	}
}
