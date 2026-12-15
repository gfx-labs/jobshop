package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	}
}

const hostBase = "projects:\n  js: {}\nagents:\n  a:\n    command: x\n"

// writePack writes native CUE work definitions beside the YAML service config.
func writePack(t *testing.T, dir, source, host string) {
	t.Helper()
	writeFiles(t, dir, map[string]string{
		"cue.mod/module.cue": "module: \"config.example/tests\"\nlanguage: version: \"v0.13.0\"\n",
		"pack.cue":           "package city\n" + source + "\n",
		FileName:             hostBase + "pack: pack.cue\n" + host,
	})
}

func TestPackMerge(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"p1/prompts/dev.md": "pack prompt\n"})
	writePack(t, dir, `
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
	c, err := LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err)
	p := c.Pools["dev"]
	assert.Equal(t, "/src", p.Repo)
	assert.Equal(t, 5, p.MaxSessions, "host overrides one field")
	assert.Equal(t, "2m", p.IdleTimeout, "later instance overrides earlier")
	assert.Equal(t, "pack prompt\n", p.Prompt)
	assert.Equal(t, "js", p.Project)
	assert.Equal(t, "Plan /src", c.Triggers["t"].Ticket.Title)
	assert.Equal(t, []string{"c"}, c.Triggers["t"].Ticket.Labels)
	assert.Equal(t, []string{filepath.Join(dir, "pack.cue"), filepath.Join(dir, "pack.cue"), filepath.Join(dir, FileName)}, c.Sources["pools.dev"])
}

func TestPromptFileInHost(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{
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
			dir := t.TempDir()
			writePack(t, dir, tc.source, "")
			_, err := LoadFile(filepath.Join(dir, FileName))
			require.ErrorContains(t, err, tc.want)
			assert.Contains(t, err.Error(), "pack.cue")
		})
	}
}

func TestLoadFileWithRewrite(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{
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
		dir := t.TempDir()
		writeFiles(t, dir, map[string]string{"jobshop.yaml": base + tc.yaml})
		_, err := LoadFile(filepath.Join(dir, "jobshop.yaml"))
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
	writeFiles(t, dir, map[string]string{"jobshop.yaml": hostBase})
	c, err := LoadFile(filepath.Join(dir, "jobshop.yaml"))
	require.NoError(t, err)
	assert.Equal(t, []string{"correction", "failure", "workaround"}, c.LearningKinds(), "default unchanged")

	writePack(t, dir, `learnings: kinds: ["blocker"]`, "learnings:\n  kinds: [friction, \"review-*\"]\n")
	c, err = LoadFile(filepath.Join(dir, "jobshop.yaml"))
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"blocker", "friction", "review-*"}, c.LearningKinds())

	for _, bad := range []string{"Friction", "a/b", "["} {
		writeFiles(t, dir, map[string]string{"jobshop.yaml": hostBase + "learnings:\n  kinds: [\"" + bad + "\"]\n"})
		_, err = LoadFile(filepath.Join(dir, "jobshop.yaml"))
		require.ErrorContains(t, err, "learnings.kinds", bad)
	}
	writeFiles(t, dir, map[string]string{"jobshop.yaml": hostBase + `workflows:
  w:
    steps: [{id: s, pool: dev, title: t, prompt: p}]
pools:
  dev: {agent: a, dir: /tmp}
triggers:
  t:
    when: {learnings: {min: 1, source: human}}
    run: {workflow: w}
`})
	_, err = LoadFile(filepath.Join(dir, "jobshop.yaml"))
	require.ErrorContains(t, err, "learnings.source")
}
