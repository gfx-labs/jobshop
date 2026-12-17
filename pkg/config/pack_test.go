package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// WriteFiles creates a fixture tree relative to the test's config directory.
func WriteFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
		testutil.WriteText(t, p, body)
	}
}

const (
	fixtureModule = "module: \"config.example/tests\"\nlanguage: version: \"v0.13.0\"\n"
	hostBase      = "projects:\n  js: {}\nagents:\n  a:\n    command: x\n"
)

// WritePackFixture pairs a CUE module with the full YAML service document.
func WritePackFixture(t *testing.T, dir, source, service string) {
	t.Helper()
	WriteFiles(t, dir, map[string]string{
		"cue.mod/module.cue": fixtureModule,
		"pack.cue":           "package city\n" + source + "\n",
		FileName:             service,
	})
}

func writePack(t *testing.T, dir, source, host string) {
	t.Helper()
	WritePackFixture(t, dir, source, hostBase+"pack: pack.cue\n"+host)
}

func loadPack(t *testing.T, dir, source, host string) (*Config, error) {
	t.Helper()
	writePack(t, dir, source, host)
	return LoadFile(filepath.Join(dir, FileName))
}

func mustLoadPack(t *testing.T, dir, source, host string) *Config {
	t.Helper()
	c, err := loadPack(t, dir, source, host)
	require.NoError(t, err)
	return c
}

func loadService(t *testing.T, dir, text string) (*Config, error) {
	t.Helper()
	path := filepath.Join(dir, FileName)
	testutil.WriteText(t, path, text)
	return LoadFile(path)
}

func TestPackMerge(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{"p1/prompts/dev.md": "pack prompt\n"})
	c := mustLoadPack(t, dir, `
packs: p1: {
 path: "p1"
 prefix: ""
 vars: {repo: "/src", n: 2}
 pools: dev: {agent: "a", repo: vars.repo, max_sessions: vars.n, prompt_file: "prompts/dev.md", idle_timeout: "1m"}
 triggers: t: {when: {pool: "dev", ready_below: 1}, ticket: {title: "Plan \(vars.repo)", labels: ["a", "b"]}}
}
packs: p2: {path: ".", prefix: "", pools: dev: idle_timeout: "2m"}
`, `pools:
  dev: {max_sessions: 5}
triggers:
  t:
    ticket: {labels: [c]}
`)
	p := c.Pools["dev"]
	assert.Equal(t, "/src", p.Repo)
	assert.Equal(t, 5, p.MaxSessions, "host overrides one field")
	assert.Equal(t, Dur("2m"), p.IdleTimeout, "later instance overrides earlier")
	assert.Equal(t, "pack prompt\n", p.Prompt)
	assert.Equal(t, "js", p.Project)
	assert.Equal(t, "Plan /src", c.Triggers["t"].Ticket.Title)
	assert.Equal(t, []string{"c"}, c.Triggers["t"].Ticket.Labels)
	assert.Equal(t, []string{filepath.Join(dir, "pack.cue"), filepath.Join(dir, "pack.cue"), filepath.Join(dir, FileName)}, c.Sources["pools.dev"])
}

func TestPromptFileInHost(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{
		"jobshop.yaml": hostBase + "pools:\n  dev:\n    agent: a\n    dir: /w\n    prompt_file: p.md\n",
		"p.md":         "hello",
	})
	c, err := LoadFile(filepath.Join(dir, "jobshop.yaml"))
	require.NoError(t, err)
	assert.Equal(t, "hello", c.Pools["dev"].Prompt)
	assert.Empty(t, c.Pools["dev"].PromptFile)
}

func TestPackErrors(t *testing.T) {
	for _, tc := range []struct{ name, source, want string }{
		{"incomplete var", `packs: p: {path: ".", vars: repo: string, pools: dev: {agent: "a", repo: vars.repo}}`, "incomplete"},
		{"prompt and prompt_file", `pools: dev: {agent: "a", dir: "/w", prompt: "x", prompt_file: "y.md"}`, "not both"},
		{"missing prompt file", `pools: dev: {agent: "a", dir: "/w", prompt_file: "nope.md"}`, "pools.dev.prompt_file"},
		{"unknown pack key", `packs: p: {path: ".", projects: x: {}}`, "projects"},
		{"validation names pack", `pools: dev: {agent: "zz", dir: "/w"}`, `unknown agent "zz"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadPack(t, t.TempDir(), tc.source, "")
			require.ErrorContains(t, err, tc.want)
			assert.Contains(t, err.Error(), "pack.cue")
		})
	}
}

func TestLoadFileWithRewrite(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{
		"old/cue.mod/module.cue": "module: \"old.example/tests\"\nlanguage: version: \"v0.13.0\"\n",
		"new/cue.mod/module.cue": "module: \"new.example/tests\"\nlanguage: version: \"v0.13.0\"\n",
		"old/pack.cue": `package city
pools: op: {agent: "a", repo: "/src", idle_timeout: "1m"}
`,
		"new/pack.cue": `package city
pools: op: {agent: "a", repo: string, idle_timeout: "1m"}
`,
		FileName: hostBase + "pack: old/pack.cue\n",
	})
	f := filepath.Join(dir, FileName)
	_, err := LoadFile(f)
	require.NoError(t, err)
	_, err = LoadFileWith(f, func(p string) string { return strings.Replace(p, "old", "new", 1) })
	require.ErrorContains(t, err, "incomplete")
	assert.Contains(t, err.Error(), "new/pack.cue")
}

// TestMinimalPackDoc loads the minimal pack from docs/packs.md and the
// README (a copy in testdata/minimal; keep them in sync).
func TestMinimalPackDoc(t *testing.T) {
	c, err := LoadFile(filepath.Join("testdata", "minimal", "jobshop.yaml"))
	require.NoError(t, err)
	require.Equal(t, "/srv/widget", c.Pools["work"].Repo)
	require.Equal(t, 1, c.Pools["work"].MaxSessions)
	require.Len(t, c.Workflows["change"].Steps, 2)
}

// TestEscalationConfig: chat_pool must be a chat pool with a prompt, and
// prompts may only use the escalation vars.
func TestEscalationConfig(t *testing.T) {
	base := "projects:\n  js: {}\nagents:\n  a: {command: x}\npools:\n  dev: {agent: a, dir: /w}\n  chat: {agent: a, type: chat, dir: /w}\n"
	for name, tc := range map[string]struct{ yaml, err string }{
		"ok":        {"escalation: {chat_pool: chat, prompt: \"t {{.ticket}} {{.body}}\", pool_prompt: \"p {{.pool}} {{.error}}\"}\n", ""},
		"not chat":  {"escalation: {chat_pool: dev, prompt: x}\n", "not a chat pool"},
		"unknown":   {"escalation: {chat_pool: nope, prompt: x}\n", "unknown pool"},
		"no prompt": {"escalation: {chat_pool: chat}\n", "needs prompt"},
		"bad var":   {"escalation: {chat_pool: chat, prompt: \"{{.issue}}\"}\n", "uses {{.issue}}"},
		"hold var":  {"escalation: {chat_pool: chat, hold_prompt: \"{{.issue}}\"}\n", "uses {{.issue}}"},
		"empty":     {"escalation: {}\n", ""},
	} {
		_, err := loadService(t, t.TempDir(), base+tc.yaml)
		if tc.err == "" {
			assert.NoError(t, err, name)
		} else {
			require.Error(t, err, name)
			assert.Contains(t, err.Error(), tc.err, name)
		}
	}
}

// TestLearningKindsConfig: learnings.kinds (#524) defaults to the three
// built-in kinds, packs append to the host's list, and a pattern that can
// match no kind is a load error.
func TestLearningKindsConfig(t *testing.T) {
	dir := t.TempDir()
	c, err := loadService(t, dir, hostBase)
	require.NoError(t, err)
	assert.Equal(t, []string{"correction", "failure", "workaround"}, c.LearningKinds(), "default unchanged")

	c, err = loadPack(t, dir, `learnings: kinds: ["blocker"]`, "learnings:\n  kinds: [friction, \"review-*\"]\n")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"blocker", "friction", "review-*"}, c.LearningKinds())

	for _, bad := range []string{"Friction", "a/b", "["} {
		_, err = loadService(t, dir, hostBase+"learnings:\n  kinds: [\""+bad+"\"]\n")
		require.ErrorContains(t, err, "learnings.kinds", bad)
	}
	_, err = loadService(t, dir, hostBase+`workflows:
  w:
    steps: [{id: s, pool: dev, title: t, prompt: p}]
pools:
  dev: {agent: a, dir: /tmp}
triggers:
  t:
    when: {learnings: {min: 1, source: human}}
    run: {workflow: w}
`)
	require.ErrorContains(t, err, "learnings.source")
}

func TestCUEPack(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.CopyFS(dir, os.DirFS("testdata/cue-starlark-example")))
	WriteFiles(t, dir, map[string]string{
		"packs/demo/prompt.md": "Work on {{.repo}} using {{.branch}}.\n",
		"instances.cue": `package city
import demopack "jobshop.example/automation/packs/demo"
packs: qa: demopack.#Pack & {vars: repo: "acme/second"}
pools: "demo-dev": max_sessions: 2
`,
		"packs/demo/hooks.cue": `package demo
#Pack: {
    workflows: callback: {
        on_start: "hooks.star:begin"
        on_step_completed: "hooks.star:completed"
    }
    triggers: wake: {
        when: cron: "0 * * * *"
        handler: "hooks.star:handle"
    }
}
`,
		"packs/demo/hooks.star": fixtureHooks,
	})
	c, err := LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err)
	assert.Equal(t, "demo", c.Pools["demo-dev"].Agent)
	assert.Equal(t, 2, c.Pools["demo-dev"].MaxSessions)
	assert.Equal(t, "Work on acme/widget using main.\n", c.Pools["demo-dev"].Prompt)
	assert.Equal(t, "Work on acme/second using main.\n", c.Pools["qa-dev"].Prompt)
	assert.Contains(t, c.Workflows["demo-change"].Steps[0].Prompt, "{{.task}}", "CUE prompt files keep runtime templates")
	assert.Equal(t, "demo-dev", c.Workflows["demo-change"].Steps[0].Pool)
	assert.Contains(t, c.Disabled.Workflows, "qa-change")
	require.Len(t, c.Instances, 2)
	assert.Equal(t, "demo-", c.Instances[0].Prefix)
	assert.Equal(t, "main", c.Instances[0].Vars["branch"])
	assert.Equal(t, false, c.Instances[1].Vars["enabled"])
	assert.Equal(t, []string{"qa-dev"}, c.Instances[1].Pools)
	imported := filepath.Join(dir, "packs/demo/pack.cue")
	assert.Contains(t, c.Sources["pools.demo-dev"], imported)
	assert.Contains(t, c.Sources["pools.demo-dev"], filepath.Join(dir, "instances.cue"))
	assert.Contains(t, c.Sources["pools.demo-dev.prompt"], filepath.Join(dir, "packs/demo/prompt.md"))
	assert.Contains(t, c.Watch.Files, imported)
	assert.Contains(t, c.Watch.Files, filepath.Join(dir, "cue.mod/module.cue"))
	assert.Contains(t, c.Watch.CUEDirs, filepath.Join(dir, "packs/demo"))
	assert.Contains(t, c.Watch.CUEDirs, dir)
	assert.NotContains(t, c.Watch.Dirs, dir)
	script := filepath.Join(dir, "packs/demo/hooks.star")
	assert.Equal(t, script+":begin", c.Workflows["demo-callback"].OnStart)
	assert.Equal(t, script+":completed", c.Workflows["qa-callback"].OnStepCompleted)
	assert.Equal(t, script+":handle", c.Triggers["demo-wake"].Handler)
	assert.Contains(t, c.Sources["workflows.demo-callback.on_start"], script)
	assert.Contains(t, c.Sources["triggers.demo-wake.handler"], script)
	assert.Contains(t, c.Watch.Files, script)

	acceptFixtureHooks(t, c)
	root := Root{Dir: dir}
	require.NoError(t, SaveLastGood(root.LastGood(), c))
	WriteFiles(t, dir, map[string]string{"packs/demo/broken.cue": "package demo\n#Pack: pools: broken: {agent: \"unknown\", dir: \".\", max_sessions: 0}\n"})
	last, err := LoadOrLastGood(root)
	require.ErrorIs(t, err, pack.ErrPack)
	require.NotNil(t, last)
	assert.Equal(t, c.Pools["demo-dev"].Agent, last.Pools["demo-dev"].Agent)
	assert.Equal(t, c.Pools["demo-dev"].MaxSessions, last.Pools["demo-dev"].MaxSessions)
	assert.Equal(t, c.Pools["demo-dev"].Prompt, last.Pools["demo-dev"].Prompt)
	assert.Contains(t, err.Error(), "broken.cue")
}

func TestCUEPackErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		pack string
		want string
	}{
		{"constraint", "pools: dev: {agent: \"a\", dir: \"/w\", max_sessions: >=0 & -1}", "max_sessions"},
		{"incomplete", "pools: dev: {agent: \"a\", dir: \"/w\", max_sessions: int}", "incomplete value"},
		{"host setting", "telemetry: {}", "telemetry"},
		{"unknown work field", "pools: dev: {agent: \"a\", dir: \"/w\", unknown_setting: true}", "unknown_setting"},
		{"missing asset base", "packs: demo: {pools: {}}", "packs.demo.path"},
		{"missing asset directory", "packs: demo: {path: \"missing\"}", "packs.demo.path"},
		{"asset base is a file", "packs: demo: {path: \"pack.cue\"}", "path must name a directory"},
		{"bad instance shape", "packs: demo: []", "packs.demo must be a mapping"},
		{"bad prefix", "packs: demo: {path: \".\", prefix: \"INVALID\"}", "prefix"},
		{"bad vars", "packs: demo: {path: \".\", vars: []}", "vars must be a mapping"},
		{"pools_from unknown", "packs: demo: {path: \".\", pools_from: \"nope\"}", `pools_from "nope" must name another packs entry`},
		{"pools_from itself", "packs: demo: {path: \".\", pools_from: \"demo\"}", "must name another packs entry"},
		{"pools_from chain", "packs: a: {path: \".\"}\npacks: b: {path: \".\", pools_from: \"a\"}\npacks: c: {path: \".\", pools_from: \"b\"}", "that entry takes its pools from a"},
		{"pools_from undeclared pool", "packs: a: {path: \".\"}\npacks: b: {path: \".\", pools_from: \"a\", pools: extra: {agent: \"x\", dir: \"/w\"}}", "pool b-extra is not declared by pools_from a"},
		{"user-set pack vars", `packs: demo: {path: ".", workflows: bad: {pack_vars: x: 1, steps: [{id: "s", pool: "dev", title: "t", prompt: "p"}]}}`, "pack_vars is set by the loader"},
		{"bad hook entry", "workflows: bad: on_start: \"hook.star\"", "expected file.star:function"},
		{"missing hook file", "workflows: bad: on_start: \"missing.star:begin\"", "workflows.bad.on_start"},
		{"hook is directory", "triggers: bad: handler: \".:handle\"", "script must be a regular file"},
		{"invalid Go model", "resources: browser: {max: -1}", "max must"},
		{"external import", "import \"remote.example/packs/demo\"\npacks: demo: demo.#Pack", "offline"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			WriteFiles(t, dir, map[string]string{
				FileName:             "pack: pack.cue\n",
				"cue.mod/module.cue": "module: \"city.example/test@v0\"\nlanguage: version: \"v0.17.0\"\ndeps: \"remote.example/packs@v0\": {v: \"v0.1.0\", default: true}\n",
				pack.FileName:        "package city\n" + tc.pack + "\n",
			})
			_, err := LoadFile(filepath.Join(dir, FileName))
			require.ErrorContains(t, err, tc.want)
			assert.True(t, errors.Is(err, pack.ErrPack))
			assert.Contains(t, err.Error(), pack.FileName)
		})
	}
}

const routedPack = `
#Pack: {
    path: "."
    prefix: *"" | string
    vars: {
        dev_pool: *"\(prefix)dev" | string
    }
    pools: {
        dev: {agent: "a", dir: "/w"}
        "dev-sonnet": {agent: "a", dir: "/w"}
    }
    workflows: "pr-work": {
        vars: ["issue", "dev_pool"]
        steps: [{id: "implement", pool: "{{.dev_pool}}", retry_pool: "dev", prompt: "x", title: "Implement {{.issue}}"}]
    }
}
`

const routedInstances = `packs: gh: #Pack
packs: gz: #Pack & {prefix: "gz-"}`

func loadRouted(t *testing.T, instances string) *Config {
	t.Helper()
	return mustLoadPack(t, t.TempDir(), routedPack+instances, "")
}

func TestPackDefaultPrefix(t *testing.T) {
	c := loadRouted(t, routedInstances)
	for _, tc := range []struct{ workflow, want string }{
		{"pr-work", "dev"},
		{"gz-pr-work", "gz-dev"},
	} {
		w := c.Workflows[tc.workflow]
		assert.Equal(t, tc.want, w.PackVars["dev_pool"], tc.workflow)
		vars := map[string]any{"issue": "7"}
		for k, v := range w.PackVars {
			vars[k] = v
		}
		pool, err := c.ResolvePool(&w, w.Steps[0].Pool, vars)
		require.NoError(t, err)
		assert.Equal(t, tc.want, pool, tc.workflow)
		assert.Equal(t, tc.want, w.Steps[0].RetryPool)
	}
	assert.Equal(t, "gz-dev", c.Instances[1].Vars["dev_pool"])

	c = loadRouted(t, `packs: gz: #Pack & {prefix: "gz-", vars: dev_pool: "gz-dev-sonnet"}`)
	assert.Equal(t, "gz-dev-sonnet", c.Workflows["gz-pr-work"].PackVars["dev_pool"])
}

func TestCheckInstancePool(t *testing.T) {
	c := loadRouted(t, routedInstances)
	require.NoError(t, c.CheckInstancePool("gz-pr-work", "gz-dev"))
	require.NoError(t, c.CheckInstancePool("pr-work", "dev-sonnet"))
	require.NoError(t, c.CheckInstancePool("gz-pr-work", "host-pool"))
	err := c.CheckInstancePool("gz-pr-work", "dev")
	require.ErrorContains(t, err, `pool "dev" belongs to pack instance`)
	assert.Contains(t, err.Error(), "prefix gz-")
	require.Error(t, c.CheckInstancePool("pr-work", "gz-dev-sonnet"))
}

func TestRootPack(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{
		"cue.mod/module.cue": fixtureModule,
		FileName:             "pack: work/pack.cue\ntelemetry: {instance: root-pack-test}\n",
		"work/pack.cue": `package city
import child "config.example/tests/work/child"
default_project: "js"
projects: js: prefix: "j"
resources: browser: max: 2
meta_packs: ["custom"]
agents: a: command: "x"
packs: app: child.#Pack
pools: "app-dev": max_sessions: 2
`,
		"work/child/pack.cue": `package child
import base "config.example/tests/work/base"
#Pack: base.#Pack & {
    path: "child"
    pools: dev: {prompt_file: "p.md", sandbox: profiles: ["sys"]}
    sandbox_profiles: sys: ro: ["/usr"]
    workflows: w: steps: [{id: "s", pool: "dev", title: "t", prompt: "p"}]
    prompt_rules: [{name: "r", file: "rule.md"}]
    hooks: [{on: "claim", command: "true", pools: ["dev"]}]
}
`,
		"work/base/pack.cue": `package base
#Pack: {pools: dev: {agent: "a", dir: "/w", max_sessions: *1 | int, ...}, ...}
`,
		"work/child/p.md":    "work prompt\n",
		"work/child/rule.md": "rule text\n",
	})
	c, err := LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err)
	assert.Equal(t, "work/pack.cue", c.Pack)
	assert.Equal(t, "js", c.DefaultProject)
	assert.Equal(t, "j", c.Projects["js"].Prefix)
	assert.Equal(t, 2, c.Resources["browser"].Max)
	assert.Contains(t, c.MetaPacks, "custom")
	assert.Equal(t, 2, c.Pools["app-dev"].MaxSessions)
	assert.Equal(t, "work prompt\n", c.Pools["app-dev"].Prompt)
	assert.Equal(t, []string{"/usr"}, c.SandboxFor("app-dev").RO)
	assert.Contains(t, c.Sources["pools.app-dev"], filepath.Join(dir, "work/base/pack.cue"))
	assert.Contains(t, c.Sources["pools.app-dev"], filepath.Join(dir, "work/pack.cue"))
	assert.Equal(t, []string{filepath.Join(dir, "work/pack.cue")}, c.Sources["projects.js"])
	assert.Contains(t, c.Watch.Files, filepath.Join(dir, "work/pack.cue"))
	require.Len(t, c.Instances, 1)
	assert.Equal(t, "app-", c.Instances[0].Prefix)
	assert.Equal(t, "app-dev", c.Workflows["app-w"].Steps[0].Pool)
	assert.Equal(t, "app-r", c.PromptRules[0].Name)
	assert.Equal(t, "rule text\n", c.PromptRules[0].Text)
	assert.Equal(t, []string{"app-dev"}, c.Hooks[0].Pools)

	c, err = loadService(t, dir, "pack: work/pack.cue\npools: {app-dev: {max_sessions: 3}}\n")
	require.NoError(t, err)
	assert.Equal(t, 3, c.Pools["app-dev"].MaxSessions)
	assert.Equal(t, "a", c.Pools["app-dev"].Agent)

	r := Root{Dir: dir}
	require.NoError(t, SaveLastGood(r.LastGood(), c))
	WriteFiles(t, dir, map[string]string{"work/pack.cue": "package city\nstore: driver: \"sqlite\"\n"})
	got, err := LoadOrLastGood(r)
	require.ErrorIs(t, err, pack.ErrPack)
	require.NotNil(t, got)
	assert.Contains(t, got.Pools, "app-dev")
}

func TestRootPackErrors(t *testing.T) {
	for _, tc := range []struct {
		name, service, body, want string
		packError                 bool
	}{
		{"missing file", "pack: missing.cue\n", "", "missing.cue", true},
		{"invalid reference", "pack: [pack.cue]\n", "", "pack", false},
		{"empty reference", "pack: ''\n", "", "file path is required", false},
		{"host-only setting", "pack: pack.cue\n", "telemetry: {}", "telemetry", true},
		{"invalid child", "pack: pack.cue\n", `packs: app: {prefix: "app-"}`, "asset directory is required", true},
		{"custom filename validation", "pack: work.cue\n", `projects: "bad/name": {}`, "project name", true},
		{"resource validation", "pack: pack.cue\n", `resources: browser: max: -1`, "max must", true},
		{"host validation is fatal", "pack: pack.cue\nstore: {driver: unknown}\n", "", "unknown driver", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			WritePackFixture(t, dir, tc.body, tc.service)
			if tc.name == "custom filename validation" {
				WriteFiles(t, dir, map[string]string{"work.cue": "package city\n" + tc.body + "\n"})
			}
			_, err := LoadFile(filepath.Join(dir, FileName))
			require.ErrorContains(t, err, tc.want)
			assert.Equal(t, tc.packError, errors.Is(err, pack.ErrPack))
		})
	}
}

func TestDeskEmbedsParse(t *testing.T) {
	c := MustParseConfig(t, hostBase+`desk:
  embeds:
    - id: grafana
      label: Grafana
      url: https://grafana.example/d/abc?kiosk
      sandbox: [allow-forms, allow-same-origin]
      allow: [fullscreen]
    - id: local
      label: local app
      url: http://127.0.0.1:3000/
`)
	require.Len(t, c.Desk.Embeds, 2)
	assert.Equal(t, "grafana", c.Desk.Embeds[0].ID, "config order is kept")
	assert.Equal(t, []string{"allow-scripts", "allow-forms", "allow-same-origin"}, c.Desk.Embeds[0].SandboxTokens())
	assert.Equal(t, "https://grafana.example", c.Desk.Embeds[0].Origin())
	assert.Equal(t, []string{"allow-scripts"}, c.Desk.Embeds[1].SandboxTokens(), "restrictive default")
	assert.Equal(t, "http://127.0.0.1:3000", c.Desk.Embeds[1].Origin())

	none := MustParseConfig(t, hostBase)
	assert.Empty(t, none.Desk.Embeds, "no embeds: Desk is unchanged")
}

func TestDeskEmbedsRejected(t *testing.T) {
	ok := func(extra string) string {
		return "id: a\nlabel: A\nurl: https://a.example/\n" + extra
	}
	cases := map[string]struct{ entry, want string }{
		"empty id":            {"id: \"\"\nlabel: A\nurl: https://a.example/", "id"},
		"uppercase id":        {"id: Grafana\nlabel: A\nurl: https://a.example/", "id"},
		"path id":             {"id: a/b\nlabel: A\nurl: https://a.example/", "id"},
		"built in id":         {"id: system\nlabel: A\nurl: https://a.example/", "reserved"},
		"embed id":            {"id: embed\nlabel: A\nurl: https://a.example/", "reserved"},
		"empty label":         {"id: a\nlabel: \"\"\nurl: https://a.example/", "label"},
		"blank label":         {"id: a\nlabel: \"  \"\nurl: https://a.example/", "label"},
		"padded label":        {"id: a\nlabel: \" A\"\nurl: https://a.example/", "label"},
		"long label":          {"id: a\nlabel: " + strings.Repeat("x", 40) + "\nurl: https://a.example/", "label"},
		"no url":              {"id: a\nlabel: A", "url is required"},
		"javascript":          {"id: a\nlabel: A\nurl: \"javascript:alert(1)\"", "scheme"},
		"data":                {"id: a\nlabel: A\nurl: \"data:text/html,<b>\"", "scheme"},
		"file":                {"id: a\nlabel: A\nurl: file:///etc/passwd", "scheme"},
		"relative":            {"id: a\nlabel: A\nurl: /other", "scheme"},
		"protocol relative":   {"id: a\nlabel: A\nurl: //a.example/", "scheme"},
		"userinfo":            {"id: a\nlabel: A\nurl: https://user:pw@a.example/", "credentials"},
		"user only":           {"id: a\nlabel: A\nurl: https://user@a.example/", "credentials"},
		"opaque":              {"id: a\nlabel: A\nurl: \"https:a.example\"", "host"},
		"no host":             {"id: a\nlabel: A\nurl: \"https:///x\"", "host"},
		"space":               {"id: a\nlabel: A\nurl: \"https://a.example/a b\"", "ASCII"},
		"non ascii host":      {"id: a\nlabel: A\nurl: \"https://ä.example/\"", "ASCII"},
		"host chars":          {"id: a\nlabel: A\nurl: \"https://a_b.example/\"", "host"},
		"token in query":      {"id: a\nlabel: A\nurl: \"https://a.example/?token=abc\"", "credential"},
		"token in fragment":   {"id: a\nlabel: A\nurl: \"https://a.example/#access_token=abc\"", "credential"},
		"encoded secret key":  {"id: a\nlabel: A\nurl: \"https://a.example/?api%5Fkey=1\"", "credential"},
		"plain http remote":   {"id: a\nlabel: A\nurl: http://a.example/", "plain http"},
		"bad sandbox":         {ok("sandbox: [allow-top-navigation]"), "sandbox"},
		"typo sandbox":        {ok("sandbox: [allow-script]"), "sandbox"},
		"orphan escape":       {ok("sandbox: [allow-popups-to-escape-sandbox]"), "allow-popups"},
		"bad allow":           {ok("allow: [camera]"), "allow"},
		"unknown field":       {ok("referrer: x"), "referrer"},
		"scalar not sequence": {ok("sandbox: allow-forms"), ""},
	}
	for name, tc := range cases {
		_, err := Parse([]byte(hostBase + "desk:\n  embeds:\n    - " + strings.ReplaceAll(strings.TrimSpace(tc.entry), "\n", "\n      ") + "\n"))
		if assert.Error(t, err, name) && tc.want != "" {
			assert.Contains(t, err.Error(), tc.want, name)
		}
	}
	_, err := Parse([]byte(hostBase + "desk:\n  embeds:\n    - {id: a, label: A, url: \"https://a.example/\"}\n    - {id: a, label: B, url: \"https://b.example/\"}\n"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate id")

	var many strings.Builder
	many.WriteString("desk:\n  embeds:\n")
	for i := range MaxDeskEmbeds + 1 {
		many.WriteString("    - {id: a" + strings.Repeat("b", i) + ", label: A, url: \"https://a.example/\"}\n")
	}
	_, err = Parse([]byte(hostBase + many.String()))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "at most")
}

func TestDeskEmbedsAllowed(t *testing.T) {
	for _, url := range []string{
		"https://a.example/",
		"http://localhost:8080/x?y=1",
		"http://127.0.0.1:3000",
		"http://[::1]:3000/",
		"http://app.localhost/",
		"https://a.example/path?q=1#frag",
	} {
		assert.NoError(t, DeskEmbed{ID: "a", Label: "A", URL: url}.Check(), url)
	}
	assert.NoError(t, DeskEmbed{ID: "a", Label: "A", URL: "http://intranet.example/", AllowHTTP: true}.Check(), "explicit plain http")
}

func TestDeskEmbedsNotInPacks(t *testing.T) {
	_, err := loadPack(t, t.TempDir(), `packs: p: {path: ".", desk: embeds: [{id: "a", label: "A", url: "https://a.example/"}]}`, "")
	assert.Error(t, err, "a pack cannot add an embed")
}
