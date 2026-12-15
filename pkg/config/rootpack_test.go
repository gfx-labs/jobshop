package config

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/pack"
)

func TestRootPack(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{
		"cue.mod/module.cue": fixturePack["cue.mod/module.cue"],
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

	writeFiles(t, dir, map[string]string{FileName: "pack: work/pack.cue\npools: {app-dev: {max_sessions: 3}}\n"})
	c, err = LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err)
	assert.Equal(t, 3, c.Pools["app-dev"].MaxSessions)
	assert.Equal(t, "a", c.Pools["app-dev"].Agent)

	r := Root{Dir: dir}
	require.NoError(t, SaveLastGood(r.LastGood(), c))
	writeFiles(t, dir, map[string]string{"work/pack.cue": "package city\nstore: driver: \"sqlite\"\n"})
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
			writeFiles(t, dir, map[string]string{
				FileName:             tc.service,
				"cue.mod/module.cue": fixturePack["cue.mod/module.cue"],
				"pack.cue":           "package city\n" + tc.body + "\n",
			})
			if tc.name == "custom filename validation" {
				writeFiles(t, dir, map[string]string{"work.cue": "package city\n" + tc.body + "\n"})
			}
			_, err := LoadFile(filepath.Join(dir, FileName))
			require.ErrorContains(t, err, tc.want)
			assert.Equal(t, tc.packError, errors.Is(err, pack.ErrPack))
		})
	}
}
