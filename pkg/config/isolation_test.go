package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
)

const isoBase = `
projects: {js: {}}
agents:
  fake:
    command: /bin/true
    isolation: {limits: {cpu: "2", memory: 4G}}
pools:
`

// TestIsolationMerge: user and limits each come whole from the most
// specific level; pasta deny CIDRs append like sandbox paths (#388).
func TestIsolationMerge(t *testing.T) {
	c := config.MustParseConfig(t, `
projects: {js: {}}
defaults:
  isolation: {user: {uid: 1000, map_uid: 231072, map_gid: 231072, groups: [jobshop, "100"]}}
  sandbox: {backend: bubblewrap, network: pasta, deny: [10.0.0.0/8]}
agents:
  fake:
    command: /bin/true
    isolation: {limits: {cpu: "2", memory: 4G}}
pools:
  a: {agent: fake, dir: /tmp}
  b:
    agent: fake
    dir: /tmp
    isolation: {limits: {memory: 1G, pids: 64}}
    sandbox: {deny: [192.168.0.0/16]}
  c:
    agent: fake
    dir: /tmp
    sandbox: {network: host}
`)
	a := c.IsolationFor("a")
	require.NotNil(t, a.User)
	assert.Equal(t, 231072, a.User.MapUID)
	assert.Equal(t, 1000, a.User.GIDOrUID(), "gid defaults to uid")
	assert.Equal(t, []string{"jobshop", "100"}, a.User.Groups)
	require.NotNil(t, a.Limits)
	assert.Equal(t, "4G", a.Limits.Memory)

	b := c.IsolationFor("b")
	assert.Equal(t, "1G", b.Limits.Memory)
	assert.Empty(t, b.Limits.CPU, "pool limits replace the agent's whole")
	assert.Equal(t, []string{"10.0.0.0/8", "192.168.0.0/16"}, c.SandboxFor("b").Deny)
	assert.Equal(t, "pasta", c.SandboxFor("b").Network)
	assert.Empty(t, c.SandboxFor("c").Deny, "deny is dropped off pasta")

	// No isolation anywhere: zero value, nothing changes (#388).
	plain := config.MustParseConfig(t, "projects: {js: {}}\nagents: {f: {command: /bin/true}}\npools: {p: {agent: f, dir: /tmp}}\n")
	assert.Equal(t, config.Isolation{}, plain.IsolationFor("p"))
}

func TestIsolationErrors(t *testing.T) {
	for _, bad := range []string{
		"  p: {agent: fake, dir: /tmp, isolation: {limits: {cpu: lots}}}\n",
		"  p: {agent: fake, dir: /tmp, isolation: {limits: {cpu: \"0\"}}}\n",
		"  p: {agent: fake, dir: /tmp, isolation: {limits: {memory: 4X}}}\n",
		"  p: {agent: fake, dir: /tmp, isolation: {limits: {pids: -1}}}\n",
		"  p: {agent: fake, dir: /tmp, isolation: {user: {uid: 0, map_uid: 0, map_gid: 1}}}\n",
		"  p: {agent: fake, dir: /tmp, isolation: {user: {uid: 0, map_uid: 1, map_gid: 1, groups: [\"-3\"]}}}\n",
		"  p: {agent: fake, dir: /tmp, sandbox: {network: pasta, deny: [not-a-cidr]}}\n",
		"  p: {agent: fake, dir: /tmp, sandbox: {network: host, deny: [10.0.0.0/8]}}\n",
		"  p: {agent: fake, dir: /tmp, sandbox: {network: slirp}}\n",
		`  p: {agent: fake, dir: /tmp, isolation: {user: {uid: 0, map_uid: 1, map_gid: 1, groups: ["100"], per_session: {range: 0}}}}` + "\n",
		`  p: {agent: fake, dir: /tmp, isolation: {user: {uid: 0, map_uid: 1, map_gid: 1, per_session: {range: 4}}}}` + "\n",
	} {
		_, err := config.Parse([]byte(isoBase + bad))
		assert.Error(t, err, bad)
	}
}

func TestPerSession(t *testing.T) {
	c := config.MustParseConfig(t, isoBase+`  p: {agent: fake, dir: /tmp, isolation: {user: {uid: 0, map_uid: 100000, map_gid: 100000, groups: ["100"], per_session: {range: 8}}}}`+"\n")
	assert.Equal(t, 8, c.IsolationFor("p").User.Slots())
	assert.Equal(t, 0, config.IsolationUser{}.Slots())
}

func TestLimitsValues(t *testing.T) {
	l := config.CgroupLimits{CPU: "0.5"}
	got, err := l.CPUMax()
	require.NoError(t, err)
	assert.Equal(t, "50000 100000", got)
	for in, want := range map[string]string{"": "", "max": "max", "1024": "1024", "8G": "8589934592", "512m": "536870912", "2K": "2048"} {
		got, err := config.ParseBytes(in)
		require.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
	_, err = config.ParseBytes("99999999999999999999T")
	assert.Error(t, err)
}

// TestCgroupDriver: limits.cgroup_driver and sessions_slice (#944).
func TestCgroupDriver(t *testing.T) {
	c := config.MustParseConfig(t, "projects: {js: {}}\nlimits: {cgroup_driver: systemd, cgroup: {}}\n")
	assert.True(t, c.Limits.Systemd())
	assert.NotNil(t, c.Limits.Cgroup, "the module's empty cgroup block asks for a scope per agent")
	assert.Equal(t, config.DefaultSessionsSlice, c.Limits.Slice())
	assert.Empty(t, c.Warnings)

	c = config.MustParseConfig(t, "projects: {js: {}}\nlimits: {cgroup_driver: systemd, sessions_slice: agents.slice, cgroup: {sessions_cpu: \"4\"}}\n")
	assert.Equal(t, "agents.slice", c.Limits.Slice())
	require.Len(t, c.Warnings, 1)
	assert.Contains(t, c.Warnings[0], "ignored with cgroup_driver systemd")

	c = config.MustParseConfig(t, "projects: {js: {}}\n")
	assert.False(t, c.Limits.Systemd(), "cgroupfs by default")

	for _, bad := range []string{
		"{cgroup_driver: docker}",
		"{sessions_slice: a.slice}",
		"{cgroup_driver: systemd, sessions_slice: agents}",
		"{cgroup_driver: systemd, sessions_slice: a/b.slice}",
	} {
		_, err := config.Parse([]byte("projects: {js: {}}\nlimits: " + bad + "\n"))
		assert.ErrorContains(t, err, "limits.", bad)
	}
}

// TestHostCgroup: limits.cgroup values and defaults (JOB-91).
func TestHostCgroup(t *testing.T) {
	c := config.MustParseConfig(t, "projects: {js: {}}\nlimits: {cgroup: {sessions_cpu: \"5\", controller_cpu_weight: 2000}}\n")
	hc := c.Limits.Cgroup
	require.NotNil(t, hc)
	capMax, err := hc.SessionsCPUMax()
	require.NoError(t, err)
	assert.Equal(t, "500000 100000", capMax)
	assert.Equal(t, 2000, hc.ControllerWeight())
	assert.Equal(t, config.DefaultSessionsWeight, hc.SessionsWeight())

	capMax, err = config.HostCgroup{}.SessionsCPUMax()
	require.NoError(t, err)
	assert.Equal(t, "max", capMax, "no cap unless set")

	for _, bad := range []string{
		"{sessions_cpu: lots}",
		"{sessions_cpu: \"0\"}",
		"{controller_cpu_weight: 10001}",
		"{sessions_cpu_weight: -1}",
	} {
		_, err := config.Parse([]byte("projects: {js: {}}\nlimits: {cgroup: " + bad + "}\n"))
		assert.ErrorContains(t, err, "limits.cgroup", bad)
	}
}
