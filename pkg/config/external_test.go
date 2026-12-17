package config_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func TestIdentityConfig(t *testing.T) {
	ok := `
projects:
  js: {identities: [gh]}
identities:
  gh: {kind: github-app, app_id: 1, private_key_file: /k, installations: {gfx-labs: 5}, repos: ["gfx-labs/*"]}
  lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG]}
`
	c := config.MustParseConfig(t, ok)
	n, found := c.IdentityFor([]string{"gh", "lin"}, "gfx-labs/jobshop")
	assert.True(t, found)
	assert.Equal(t, "gh", n)
	n, _ = c.IdentityFor([]string{"gh", "lin"}, "ENG")
	assert.Equal(t, "lin", n)
	_, found = c.IdentityFor([]string{"gh"}, "other/jobshop")
	assert.False(t, found)

	c, err := config.Parse([]byte("identities: {lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG], api_url: \"http://127.0.0.1:1/graphql\"}}"))
	require.NoError(t, err, "a Linear identity may set its GraphQL endpoint")
	assert.Equal(t, "http://127.0.0.1:1/graphql", c.Identities["lin"].APIURL)

	for name, bad := range map[string]string{
		"unknown kind":       "identities: {x: {kind: gitlab}}",
		"no installations":   "identities: {x: {kind: github-app, app_id: 1, private_key_file: /k, repos: [a/b]}}",
		"inline token":       "identities: {x: {kind: linear, token: abc}}",
		"mixed fields":       "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], app_id: 3}}",
		"unknown in project": "projects: {js: {identities: [nope]}}",
	} {
		_, err := config.Parse([]byte(bad))
		assert.Error(t, err, name)
	}
}

func TestGitHubTokenConfig(t *testing.T) {
	c := config.MustParseConfig(t, `
identities:
  me: {kind: github-token, token_file: /pat, repos: ["me/*"]}
  lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG], webhook_secret_file: /ws}
`)
	n, ok := c.IdentityFor(c.IdentityNames(), "me/proj")
	assert.True(t, ok)
	assert.Equal(t, "me", n)
	_, ok = c.IdentityFor(c.IdentityNames(), "other/proj")
	assert.False(t, ok)
	assert.Equal(t, config.SecretPath("/ws"), c.Identities["lin"].WebhookSecretFile)
	eps := c.IngestEndpoints()
	require.Len(t, eps, 1, "a Linear API key's webhook secret gets an endpoint")
	assert.Equal(t, "lin", eps[0].Identity)
	_, err := config.Parse([]byte(`
identities:
  lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG], webhook_secret_file: /ws}
ingest:
  endpoints: [{name: ws, source: linear, identity: lin}]
`))
	require.NoError(t, err, "an endpoint may name a linear identity")
	for name, bad := range map[string]string{
		"no token":        "identities: {x: {kind: github-token, repos: [a/b]}}",
		"no repos":        "identities: {x: {kind: github-token, token_file: /p}}",
		"bad glob":        "identities: {x: {kind: github-token, token_file: /p, repos: [\"[\"]}}",
		"installations":   "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], installations: {a: 1}}}",
		"app_id":          "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], app_id: 1}}",
		"teams":           "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], teams: [A]}}",
		"webhook secret":  "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], webhook_secret_file: /s}}",
		"app with secret": "identities: {x: {kind: github-app, app_id: 1, private_key_file: /k, installations: {a: 1}, repos: [a/b], webhook_secret_file: /s}}",
		"linear repos":    "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], repos: [a/b]}}",
		"linear slug":     "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], slug: app}}",
	} {
		_, err := config.Parse([]byte(bad))
		assert.Error(t, err, name)
	}
}

func TestLinearAppConfig(t *testing.T) {
	c := config.MustParseConfig(t, `identities: {la: {kind: linear-app, client_id_file: /i, client_secret_file: /s, workspace: w, teams: [ENG]}}`)
	n, ok := c.IdentityFor(c.IdentityNames(), "ENG")
	assert.True(t, ok)
	assert.Equal(t, "la", n)
	assert.Equal(t, config.DefaultLinearAppScopes, c.Identities["la"].LinearScopes())
	assert.Equal(t, []string{"ENG"}, c.ActivityTeams())
	for name, bad := range map[string]string{
		"no secret":    "identities: {x: {kind: linear-app, client_id_file: /i, workspace: w, teams: [A]}}",
		"token_file":   "identities: {x: {kind: linear-app, client_id_file: /i, client_secret_file: /s, token_file: /t, workspace: w, teams: [A]}}",
		"comma scopes": "identities: {x: {kind: linear-app, client_id_file: /i, client_secret_file: /s, workspace: w, teams: [A], scopes: [\"read,write\"]}}",
		"app on key":   "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], client_id_file: /i}}",
	} {
		_, err := config.Parse([]byte(bad))
		assert.Error(t, err, name)
	}
}

func TestInclude(t *testing.T) {
	dir := t.TempDir()
	service := filepath.Join(dir, config.FileName)
	module := filepath.Join(dir, "jobshop.module.yaml")
	testutil.WriteText(t, module, `
shared_tools: [/opt/mise]
attention: {resource_wait: 1h}
defaults:
  sandbox: {backend: bubblewrap}
projects:
  js: {prefix: js}
`)
	testutil.WriteText(t, service, `
include: [jobshop.module.yaml]
shared_tools: [/opt/other]
projects:
  js: {prefix: jx}
  ot: {}
`)
	c, err := config.LoadFile(service)
	require.NoError(t, err)
	assert.Equal(t, []string{"/opt/mise", "/opt/other"}, c.SharedTools, "lists append, include first")
	assert.Equal(t, config.Dur("1h"), c.Attention.ResourceWait)
	assert.Equal(t, "bubblewrap", c.Defaults.Sandbox.Backend)
	assert.Equal(t, "jx", c.Projects["js"].Prefix, "the including file wins")
	assert.Contains(t, c.Projects, "ot")

	testutil.WriteText(t, service, "include: [missing.yaml]\n")
	_, err = config.LoadFile(service)
	require.ErrorContains(t, err, "include[0]")

	testutil.WriteText(t, module, "include: [x.yaml]\n")
	testutil.WriteText(t, service, "include: [jobshop.module.yaml]\n")
	_, err = config.LoadFile(service)
	require.ErrorContains(t, err, "cannot include")

	testutil.WriteText(t, service, "include: jobshop.module.yaml\n")
	_, err = config.LoadFile(service)
	require.ErrorContains(t, err, "must be a list")
}

// TestLinkedConfigPacks: a root jobshop.yaml linked from a checkout
// resolves its packs against the checkout and its include against the
// root (#532).
func TestLinkedConfigPacks(t *testing.T) {
	root, repo := t.TempDir(), t.TempDir()
	config.WriteFiles(t, repo, map[string]string{"packs/p/dev.md": "do work"})
	config.WritePackFixture(t, repo, `projects: js: {}
packs: p: {path: "packs/p", prefix: "", pools: dev: {agent: "a", dir: "/w", prompt_file: "dev.md"}}`, "include: [jobshop.module.yaml]\npack: pack.cue\n")
	require.NoError(t, os.Symlink(filepath.Join(repo, "jobshop.yaml"), filepath.Join(root, "jobshop.yaml")))
	// The include is beside the link, so the checkout copy cannot load it.
	testutil.WriteText(t, filepath.Join(root, "jobshop.module.yaml"), "agents:\n  a:\n    command: x\n")

	c, err := config.LoadFile(filepath.Join(root, "jobshop.yaml"))
	require.NoError(t, err)
	assert.Equal(t, "do work", c.Pools["dev"].Prompt)
	assert.Equal(t, "x", c.Agents["a"].Command)
}

const profilesBase = "projects: {js: {}}\nagents: {fake: {command: /bin/true}}\n"

func loadProfilePack(t *testing.T, source, host string) *config.Config {
	t.Helper()
	dir := t.TempDir()
	config.WritePackFixture(t, dir, source, profilesBase+"pack: pack.cue\n"+host)
	c, err := config.LoadFile(filepath.Join(dir, config.FileName))
	require.NoError(t, err)
	return c
}

// TestSandboxMergeOrder (JOB-83): defaults, label rules in config order,
// agent, pool, each level's profiles before its own fields.
func TestSandboxMergeOrder(t *testing.T) {
	c := config.MustParseConfig(t, "projects: {js: {}}\n"+`
agents:
  fake:
    command: /bin/true
    sandbox: {profiles: [ag], ro: [/agent]}
sandbox_profiles:
  base: {ro: [/base-profile], network: host}
  ag: {ro: [/agent-profile]}
  r1: {ro: [/rule1-profile]}
  pl: {ro: [/pool-profile], network: none}
defaults:
  sandbox:
    backend: bubblewrap
    profiles: [base]
    ro: [/default]
  sandbox_by_label:
    - labels: ["team:a"]
      ro: [/rule1]
      profiles: [r1]
    - labels: ["team:a", "tier=prod"]
      ro: [/rule2]
      network: none
    - labels: ["team:b"]
      ro: [/other]
pools:
  p: {agent: fake, dir: /tmp, labels: ["team:a", "tier:prod"], sandbox: {profiles: [pl], ro: [/pool]}}
  q: {agent: fake, dir: /tmp, labels: ["team:b"]}
`)
	p := c.SandboxFor("p")
	assert.Equal(t, []string{
		"/base-profile", "/default",
		"/rule1-profile", "/rule1", "/rule2",
		"/agent-profile", "/agent",
		"/pool-profile", "/pool",
	}, p.RO)
	assert.Equal(t, "none", p.Network)
	assert.Equal(t, "bubblewrap", p.Backend)
	assert.Equal(t, []string{"/base-profile", "/default", "/other", "/agent-profile", "/agent"}, c.SandboxFor("q").RO)
	assert.Empty(t, c.Warnings)

	// The explanation names the level of each entry, in merge order.
	var got []string
	for _, e := range c.ExplainSandbox("p") {
		if e.Field == "ro" {
			got = append(got, e.Value+" <- "+e.Source)
		}
	}
	assert.Equal(t, []string{
		"/base-profile <- profile base (defaults)",
		"/default <- defaults",
		"/rule1-profile <- profile r1 (label rule 1 [team:a])",
		"/rule1 <- label rule 1 [team:a]",
		"/rule2 <- label rule 2 [team:a tier=prod]",
		"/agent-profile <- profile ag (agent fake)",
		"/agent <- agent fake",
		"/pool-profile <- profile pl (pool)",
		"/pool <- pool",
	}, got)
	for _, e := range c.ExplainSandbox("p") {
		if e.Field == "network" {
			assert.Equal(t, "none", e.Value)
			assert.Equal(t, "profile pl (pool)", e.Source, "the last level to set a scalar wins")
		}
	}
}

// TestLabelRuleMatchesPackInstanceLabels: a rule scoped by instance:<name>
// reaches the pools a packs entry declares, and not the host's own.
func TestLabelRuleMatchesPackInstanceLabels(t *testing.T) {
	c := loadProfilePack(t, `packs: sap: {path: ".", pools: dev: {agent: "fake", dir: "/tmp"}}`, `
sandbox_profiles:
  host: {ro: [/nix/store]}
defaults:
  sandbox_by_label:
    - {labels: ["instance:sap"], profiles: [host], backend: bubblewrap}
pools:
  own: {agent: fake, dir: /tmp}
`)
	assert.Equal(t, []string{"/nix/store"}, c.SandboxFor("sap-dev").RO)
	assert.Equal(t, "bubblewrap", c.SandboxFor("sap-dev").Backend)
	assert.Empty(t, c.SandboxFor("own").RO)
}

// TestHostAttachesProfilesToPackPool: a host pool entry adds profiles to
// a pack pool by name, with no pack var, and keeps the pack's own.
func TestHostAttachesProfilesToPackPool(t *testing.T) {
	c := loadProfilePack(t, `packs: x: {
 path: "."
 sandbox_profiles: sys: ro: ["/usr/lib"]
 isolation_profiles: mapped: user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["g"]}
 pools: dev: {agent: "fake", dir: "/tmp", sandbox: {backend: "bubblewrap", profiles: ["sys"]}, isolation: profiles: ["mapped"]}
}`, `
sandbox_profiles:
  host: {ro: [/nix/store]}
isolation_profiles:
  big: {limits: {memory: 8G}}
pools:
  x-dev: {sandbox: {profiles: [host]}, isolation: {profiles: [big]}}
`)
	assert.Equal(t, []string{"/usr/lib", "/nix/store"}, c.SandboxFor("x-dev").RO)
	assert.Equal(t, "bubblewrap", c.SandboxFor("x-dev").Backend)
	iso := c.IsolationFor("x-dev")
	require.NotNil(t, iso.User)
	require.NotNil(t, iso.Limits)
	assert.Equal(t, 100000, iso.User.MapUID)
	assert.Equal(t, "8G", iso.Limits.Memory)
}

// TestIsolationProfiles: user and limits come whole from the last level
// that sets them, profiles before the level's own fields.
func TestIsolationProfiles(t *testing.T) {
	c := config.MustParseConfig(t, profilesBase+`
isolation_profiles:
  mapped: {user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: [jobshop]}}
  small: {limits: {memory: 2G, pids: 100}}
  big: {limits: {memory: 8G}}
defaults:
  isolation: {profiles: [mapped]}
  isolation_by_label:
    - {labels: [heavy], profiles: [big]}
pools:
  a: {agent: fake, dir: /tmp, isolation: {profiles: [small]}}
  b: {agent: fake, dir: /tmp, labels: [heavy], isolation: {limits: {cpu: "2"}}}
  c: {agent: fake, dir: /tmp, labels: [heavy], isolation: {profiles: [small]}}
`)
	a := c.IsolationFor("a")
	require.NotNil(t, a.User)
	assert.Equal(t, 100000, a.User.MapUID)
	assert.Equal(t, "2G", a.Limits.Memory)
	assert.Equal(t, int64(100), a.Limits.Pids)
	b := c.IsolationFor("b")
	assert.Equal(t, "2", b.Limits.CPU)
	assert.Empty(t, b.Limits.Memory, "limits are taken whole from the pool, not merged with the rule's profile")
	assert.Equal(t, "2G", c.IsolationFor("c").Limits.Memory, "the pool's profile beats the label rule's")

	var src string
	for _, e := range c.ExplainIsolation("c") {
		if e.Field == "limits" {
			src = e.Source
		}
	}
	assert.Equal(t, "profile small (pool)", src)
}

// TestProfileErrors: unknown names, profiles naming profiles, rules with
// no labels and bad fields fail at load.
func TestProfileErrors(t *testing.T) {
	for name, bad := range map[string]string{
		"unknown sandbox profile on a rule":   "defaults:\n  sandbox_by_label: [{labels: [a], profiles: [nope]}]\n",
		"unknown isolation profile":           "pools:\n  p: {agent: fake, dir: /tmp, isolation: {profiles: [nope]}}\n",
		"unknown isolation profile on a rule": "defaults:\n  isolation_by_label: [{labels: [a], profiles: [nope]}]\n",
		"isolation profile names profiles":    "isolation_profiles:\n  x: {profiles: [y]}\n  y: {}\n",
		"isolation profile bad user":          "isolation_profiles:\n  x: {user: {uid: 1, map_uid: 0, map_gid: 1}}\n",
		"isolation profile bad limits":        "isolation_profiles:\n  x: {limits: {cpu: lots}}\n",
		"isolation profile bad name":          "isolation_profiles:\n  Bad_Name: {}\n",
		"rule without labels":                 "defaults:\n  sandbox_by_label: [{ro: [/x]}]\n",
		"isolation rule without labels":       "defaults:\n  isolation_by_label: [{limits: {pids: 5}}]\n",
		"rule with a bad label":               "defaults:\n  sandbox_by_label: [{labels: [\"a b\"], ro: [/x]}]\n",
		"rule with a relative path":           "defaults:\n  sandbox_by_label: [{labels: [a], ro: [x]}]\n",
		"unknown rule key":                    "defaults:\n  sandbox_by_label: [{labels: [a], nope: 1}]\n",
	} {
		_, err := config.Parse([]byte(profilesBase + bad))
		assert.Error(t, err, name)
	}
}

// TestLabelRuleMatchesNothingWarns: a typo in a rule's label would
// silently drop its profile, so config check says so.
func TestLabelRuleMatchesNothingWarns(t *testing.T) {
	c := config.MustParseConfig(t, profilesBase+`
defaults:
  sandbox_by_label: [{labels: ["team:typo"], ro: [/x]}]
  isolation_by_label: [{labels: ["team:a"], limits: {pids: 5}}]
pools:
  p: {agent: fake, dir: /tmp, labels: ["team:a"]}
`)
	require.Len(t, c.Warnings, 1)
	assert.Contains(t, c.Warnings[0], "sandbox_by_label[0]")
	assert.Contains(t, c.Warnings[0], "team:typo")
}

// TestIsolatedPoolAsProfiles: gasserver's isolated pool written inline and
// as profiles resolves to the same sandbox and isolation, so the same
// bwrap argv.
func TestIsolatedPoolAsProfiles(t *testing.T) {
	inline := config.MustParseConfig(t, profilesBase+`
pools:
  isolated:
    agent: fake
    dir: /tmp
    sandbox:
      backend: bubblewrap
      ro: [/nix/store, /etc/ssl, "~/.config/git"]
      rw: ["~/go", "~/.cache"]
      env_keep: [HOME, PATH, "GIT_*"]
      hide: [/proc/sys]
      network: pasta
      deny: [10.0.0.0/8, 192.168.0.0/16]
      dns: {forward: 169.254.1.1, host: 10.0.0.2}
      dns_check: example.com
    isolation:
      user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: [jobshop], per_session: {range: 8}}
      limits: {memory: 8G, pids: 4096, cpu: "4"}
`)
	profiles := config.MustParseConfig(t, profilesBase+`
sandbox_profiles:
  host:
    backend: bubblewrap
    ro: [/nix/store, /etc/ssl, "~/.config/git"]
    rw: ["~/go", "~/.cache"]
    env_keep: [HOME, PATH, "GIT_*"]
    hide: [/proc/sys]
  egress-deny:
    network: pasta
    deny: [10.0.0.0/8, 192.168.0.0/16]
    dns: {forward: 169.254.1.1, host: 10.0.0.2}
    dns_check: example.com
isolation_profiles:
  mapped:
    user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: [jobshop], per_session: {range: 8}}
    limits: {memory: 8G, pids: 4096, cpu: "4"}
pools:
  isolated:
    agent: fake
    dir: /tmp
    sandbox: {profiles: [host, egress-deny]}
    isolation: {profiles: [mapped]}
`)
	assert.Equal(t, inline.SandboxFor("isolated"), profiles.SandboxFor("isolated"))
	assert.Equal(t, inline.IsolationFor("isolated"), profiles.IsolationFor("isolated"))
}

// TestProfilesSurviveLastGood: the saved merged config keeps profiles and
// label rules, so a controller started from it merges the same sandbox.
func TestProfilesSurviveLastGood(t *testing.T) {
	c := config.MustParseConfig(t, profilesBase+`
sandbox_profiles:
  host: {backend: bubblewrap, ro: [/nix/store]}
isolation_profiles:
  mapped: {user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: [g]}}
defaults:
  sandbox_by_label: [{labels: ["tier:iso"], profiles: [host]}]
  isolation_by_label: [{labels: ["tier:iso"], profiles: [mapped]}]
pools:
  p: {agent: fake, dir: /tmp, labels: ["tier:iso"], isolation: {profiles: [mapped]}}
`)
	r := config.Root{Dir: t.TempDir()}
	require.NoError(t, config.SaveLastGood(r.LastGood(), c))
	lg, err := config.LoadLastGood(r.LastGood())
	require.NoError(t, err)
	assert.Equal(t, c.SandboxFor("p"), lg.SandboxFor("p"))
	assert.Equal(t, c.IsolationFor("p"), lg.IsolationFor("p"))
	assert.Equal(t, []string{"/nix/store"}, lg.SandboxFor("p").RO)
}
