package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/pack"
)

// Fixture packs stay independent of the operator packs' prompts and defaults.
var fixturePack = map[string]string{
	"cue.mod/module.cue": "module: \"config.example/tests\"\nlanguage: version: \"v0.13.0\"\n",
	"gh/pack.cue": `package gh
#Pack: {
    path: "gh"
    prefix: *"" | string
    let P = prefix
    vars: {
        pack_prefix: P
        repo: string
        checkout: string
        agent: *"a" | string
        tracker: *"github" | "linear"
        ws: *"" | string
        n: *2 | int
        chat: *"" | string
    }
    pools: {
        dev: {agent: vars.agent, repo: vars.checkout, max_sessions: vars.n, prompt_file: "prompts/\(vars.tracker)/dev.md"}
        plan: {agent: vars.agent, repo: vars.checkout}
    }
    workflows: {
        "pr-work": {
            vars: ["issue"]
            issue: "issue"
            repo: repoName
            tracker: trackerName
            linear_workspace: workspace
            escalate_pool: "plan"
            escalate: {chat_pool: chatPool, prompt_file: "prompts/escalation.md"}
            steps: [
                {id: "implement", pool: "dev", title: "Implement {{.issue}}", prompt_file: "prompts/\(trackerName)/implement.md"},
                {id: "merge", pool: "plan", title: "Merge {{.issue}}", prompt: "merge in {{.repo}}"},
            ]
        }
        "ci-repair": {vars: ["sha"], steps: [{id: "fix", pool: "dev", title: "Fix {{.sha}}", prompt: "x"}]}
    }
    let repoName = vars.repo
    let trackerName = vars.tracker
    let chatPool = vars.chat
    let workspace = vars.ws
    triggers: {
        replan: {when: {pool: "dev", ready_below: 1}, ticket: {title: "plan", pool: "plan"}}
        red: {
            when: check: "gh run list --repo \(vars.repo)"
            run: {workflow: "ci-repair", key: "{{.check_output}}", vars: sha: "{{.check_output}}"}
        }
    }
}
`,
	"gh/prompts/github/dev.md":       "dev with gh issue\n",
	"gh/prompts/github/implement.md": "gh issue view {{.issue}}\n",
	"gh/prompts/linear/dev.md":       "dev with jobshop linear\n",
	"gh/prompts/linear/implement.md": "jobshop linear issue {{.issue}}\n",
	"gh/prompts/escalation.md":       "run {{.run}} escalated: {{.body}}\n",
}

const (
	ghInstance    = `packs: gh: fixture.#Pack & {prefix: "", vars: {repo: "acme/widget", checkout: "/src/widget"}}`
	gizmoInstance = `packs: gz: fixture.#Pack & {prefix: "gz-", vars: {repo: "acme/gizmo", checkout: "/src/gizmo"}}`
)

func loadFixture(t *testing.T, instances string, host ...string) *Config {
	t.Helper()
	dir := t.TempDir()
	writeFiles(t, dir, fixturePack)
	service := hostBase + "pack: pack.cue\n"
	for _, extra := range host {
		service += extra
	}
	writeFiles(t, dir, map[string]string{
		"jobshop.yaml": service,
		"pack.cue":     "package city\nimport fixture \"config.example/tests/gh\"\n" + instances + "\n",
	})
	c, err := LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err)
	return c
}

func TestPackPrefix(t *testing.T) {
	c := loadFixture(t, ghInstance+"\n"+gizmoInstance)
	assert.ElementsMatch(t, []string{"dev", "plan", "gz-dev", "gz-plan"}, keys(c.Pools))
	assert.Equal(t, "/src/widget", c.Pools["dev"].Repo)
	assert.Equal(t, "/src/gizmo", c.Pools["gz-dev"].Repo)
	assert.Equal(t, "a", c.Pools["gz-dev"].Agent, "host agent is not renamed")
	w := c.Workflows["gz-pr-work"]
	assert.Equal(t, "acme/gizmo", w.Repo)
	assert.Equal(t, "gz-plan", w.EscalatePool)
	assert.Equal(t, []string{"gz-dev", "gz-plan"}, []string{w.Steps[0].Pool, w.Steps[1].Pool})
	assert.Equal(t, "gz-", w.PackVars[pack.PrefixVar])
	assert.Equal(t, "gz-dev", c.Triggers["gz-replan"].When.Pool)
	assert.Equal(t, "gz-plan", c.Triggers["gz-replan"].Ticket.Pool)
	red := c.Triggers["gz-red"]
	assert.Equal(t, "gz-ci-repair", red.Run.Workflow)
	assert.Contains(t, red.When.Check, "--repo acme/gizmo")
	assert.Equal(t, "{{.check_output}}", red.Run.Vars["sha"])
	require.Len(t, c.Instances, 2)
	assert.Empty(t, c.Instances[0].Prefix)
	assert.Equal(t, "gz-", c.Instances[1].Prefix)
	assert.Equal(t, "acme/gizmo", c.Instances[1].Vars["repo"])
	assert.ElementsMatch(t, []string{"gz-dev", "gz-plan"}, c.Instances[1].Pools)
	assert.ElementsMatch(t, []string{"gz-pr-work", "gz-ci-repair"}, c.Instances[1].Workflows)
	assert.ElementsMatch(t, []string{"gz-replan", "gz-red"}, c.Instances[1].Triggers)
}

func TestPackTrackerSelection(t *testing.T) {
	c := loadFixture(t, ghInstance)
	w := c.Workflows["pr-work"]
	assert.Equal(t, TrackerGitHub, w.Tracker)
	assert.Empty(t, w.LinearWorkspace)
	assert.Equal(t, "dev with gh issue\n", c.Pools["dev"].Prompt)
	assert.Equal(t, "gh issue view {{.issue}}\n", w.Steps[0].Prompt)

	c = loadFixture(t, `packs: gh: fixture.#Pack & {prefix: "", vars: {repo: "acme/widget", checkout: "/src/widget", tracker: "linear", ws: "acme"}}`)
	w = c.Workflows["pr-work"]
	assert.Equal(t, TrackerLinear, w.Tracker)
	assert.Equal(t, "acme", w.LinearWorkspace)
	assert.Equal(t, "dev with jobshop linear\n", c.Pools["dev"].Prompt)
	out, err := w.Render(w.Steps[0].Prompt, map[string]any{"issue": "ENG-7"})
	require.NoError(t, err)
	assert.Equal(t, "jobshop linear issue ENG-7\n", out)
}

func TestPackTypedVarsAndRender(t *testing.T) {
	c := loadFixture(t, `packs: gh: fixture.#Pack & {prefix: "", vars: {repo: "acme/widget", checkout: "/src/widget", n: 4}}`)
	assert.Equal(t, 4, c.Pools["dev"].MaxSessions)
	assert.Zero(t, c.Pools["plan"].MaxSessions)
	w := c.Workflows["pr-work"]
	vars := map[string]any{"issue": 7}
	for k, v := range w.PackVars {
		vars[k] = v
	}
	title, err := w.Render(w.Steps[0].Title, vars)
	require.NoError(t, err)
	assert.Equal(t, "Implement 7", title)
	body, err := w.Render(w.Steps[1].Prompt, vars)
	require.NoError(t, err)
	assert.Equal(t, "merge in acme/widget", body)
}

func TestPackEscalateBlock(t *testing.T) {
	c := loadFixture(t, `packs: gh: fixture.#Pack & {prefix: "", vars: {repo: "acme/widget", checkout: "/src/widget", chat: "esc"}}`, "pools:\n  esc: {agent: a, type: chat, dir: /w}\n")
	e := c.Workflows["pr-work"].Escalate
	require.NotNil(t, e)
	assert.Equal(t, "esc", e.ChatPool)
	out, err := Fill(e.Prompt, map[string]any{"run": "js-r", "body": "B"})
	require.NoError(t, err)
	assert.Equal(t, "run js-r escalated: B\n", out)

	c = loadFixture(t, ghInstance)
	require.NotNil(t, c.Workflows["pr-work"].Escalate)
	assert.Empty(t, c.Workflows["pr-work"].Escalate.ChatPool)
}

func TestPackHostStringsKept(t *testing.T) {
	c := loadFixture(t, ghInstance, "pools:\n  own: {agent: a, dir: /w, prompt: '{{.untouched}} ${SESSION_DIR}'}\n")
	assert.Equal(t, "{{.untouched}} ${SESSION_DIR}", c.Pools["own"].Prompt)
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestPackPoolsFrom(t *testing.T) {
	for _, ownerPrefix := range []string{"", "wd-"} {
		t.Run(ownerPrefix, func(t *testing.T) {
			c := loadFixture(t, `
packs: gh: fixture.#Pack & {prefix: "`+ownerPrefix+`", vars: {repo: "acme/widget", checkout: "/src/widget"}}
packs: gz: {
    path: "gh"
    pools_from: "gh"
    vars: {repo: "acme/gizmo", checkout: "/src/gizmo", pack_prefix: "gz-"}
    pools: dev: repos: "acme/gizmo": checkout: "/src/gizmo"
    workflows: "pr-work": {
        vars: ["issue"]
        repo: "acme/gizmo"
        steps: [{id: "implement", pool: "dev", title: "Implement {{.issue}}", prompt: "pool {{.pool_prefix}}dev"}]
    }
}
`)
			dev := ownerPrefix + "dev"
			assert.ElementsMatch(t, []string{dev, ownerPrefix + "plan"}, keys(c.Pools))
			assert.Equal(t, "/src/widget", c.Pools[dev].Repo)
			assert.Equal(t, "/src/gizmo", c.Pools[dev].Repos["acme/gizmo"].Checkout)
			w := c.Workflows["gz-pr-work"]
			assert.Equal(t, dev, w.Steps[0].Pool)
			prompt, err := w.Render(w.Steps[0].Prompt, w.PackVars)
			require.NoError(t, err)
			assert.Equal(t, "pool "+dev, prompt)
			assert.Equal(t, "gz-", w.PackVars[pack.PrefixVar])
			assert.Equal(t, ownerPrefix, w.PackVars[pack.PoolPrefixVar])
			require.Len(t, c.Instances, 2)
			assert.Equal(t, "gh", c.Instances[1].PoolsFrom)
			assert.Equal(t, ownerPrefix, c.Instances[1].PoolPrefix)
			assert.ElementsMatch(t, []string{dev, ownerPrefix + "plan"}, c.Instances[1].Pools)
		})
	}
}
