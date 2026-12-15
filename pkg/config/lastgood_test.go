package config

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// TestLastGood: a merged config round-trips through the last good file,
// and only pack errors fall back to it (#227).
func TestLastGood(t *testing.T) {
	dir := t.TempDir()
	writePack(t, dir, `packs: good: {
 path: "."
 prefix: ""
 vars: repo: "/src"
 pools: plan: {agent: "a", dir: "/w"}
 workflows: "pr-work": steps: [{id: "s", pool: "plan", title: "t", prompt: "in {{.repo}}"}]
}`, "")
	r := Root{Dir: dir}
	c, err := Load(r)
	require.NoError(t, err)
	require.NoError(t, SaveLastGood(r.LastGood(), c))
	lg, err := LoadLastGood(r.LastGood())
	require.NoError(t, err)
	assert.Len(t, lg.Pools, len(c.Pools))
	assert.Equal(t, c.Workflows["pr-work"].Steps[0].Prompt, lg.Workflows["pr-work"].Steps[0].Prompt)
	assert.Equal(t, c.Workflows["pr-work"].PackVars, lg.Workflows["pr-work"].PackVars)
	assert.Equal(t, c.Instances, lg.Instances)

	writeBrokenPrompt := func() {
		writePack(t, dir, `packs: p: {path: ".", prefix: "", pools: dev: {agent: "a", dir: "/w", prompt_file: "p.md"}}`, "")
		WriteFiles(t, dir, map[string]string{"p.md": "hi {{.who}}"})
	}
	// A pack with a var this binary does not set: last good, plus the error.
	writeBrokenPrompt()
	got, err := LoadOrLastGood(r)
	require.ErrorIs(t, err, pack.ErrPack)
	assert.ErrorContains(t, err, `var "who" is not set`)
	require.NotNil(t, got)
	assert.Contains(t, got.Pools, "plan", "the saved config")

	// A pack entry the validator rejects is the pack's too.
	writePack(t, dir, `pools: dev: {agent: "nosuch", dir: "/w"}`, "")
	got, err = LoadOrLastGood(r)
	require.ErrorIs(t, err, pack.ErrPack)
	require.NotNil(t, got)

	// Host errors still fail.
	WriteFiles(t, dir, map[string]string{"jobshop.yaml": hostBase + "bogus: 1\n"})
	got, err = LoadOrLastGood(r)
	require.Error(t, err)
	assert.False(t, errors.Is(err, pack.ErrPack))
	assert.Nil(t, got)

	// No last good: the pack error fails the start.
	require.NoError(t, os.Remove(r.LastGood()))
	writeBrokenPrompt()
	got, err = LoadOrLastGood(r)
	require.ErrorIs(t, err, pack.ErrPack)
	assert.Nil(t, got)
}

const fixtureHooks = "def begin(run):\n    return []\ndef completed(run, step):\n    return []\ndef handle(event, args):\n    return []\n"

func acceptFixtureHooks(t *testing.T, c *Config) {
	t.Helper()
	// Last-good snapshots require accepted hook identities, not only parsed config.
	c.HookDigests = map[string]string{}
	accept := func(entry string) {
		if entry == "" || c.HookDigests[entry] != "" {
			return
		}
		file, function, _ := strings.Cut(entry, ":")
		engine, err := automation.Load(context.Background(), filepath.Dir(file), []string{filepath.Base(file) + ":" + function}, automation.Options{})
		require.NoError(t, err)
		c.HookDigests[entry] = engine.Digest()
	}
	for _, workflow := range c.Workflows {
		accept(workflow.OnStart)
		accept(workflow.OnStepCompleted)
	}
	for _, trigger := range c.Triggers {
		accept(trigger.Handler)
	}
}

func TestLastGoodHookMetadata(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{
		"app/hooks.star": fixtureHooks,
	})
	c := mustLoadPack(t, dir, `
#Pack: {
 path: "app"
 pools: dev: {agent: "a", dir: "/w"}
 workflows: change: {on_start: "hooks.star:begin", on_step_completed: "hooks.star:completed"}
 triggers: incoming: {when: cron: "0 * * * *", handler: "hooks.star:handle"}
}
packs: first: #Pack
packs: second: #Pack
`, "")
	require.NotEmpty(t, c.Workflows["first-change"].OnStart)
	require.NotEmpty(t, c.Workflows["first-change"].OnStepCompleted)
	require.NotEmpty(t, c.Triggers["first-incoming"].Handler)
	acceptFixtureHooks(t, c)
	root := Root{Dir: dir}
	require.NoError(t, SaveLastGood(root.LastGood(), c))

	// Recovery must not need the source pack or scripts to restore its authority.
	require.NoError(t, os.Remove(filepath.Join(dir, "pack.cue")))
	require.NoError(t, os.Remove(filepath.Join(dir, "app/hooks.star")))
	last, err := LoadOrLastGood(root)
	require.ErrorIs(t, err, pack.ErrPack)
	require.NotNil(t, last)
	assert.Equal(t, c.Instances, last.Instances)
	assert.Equal(t, c.HookDigests, last.HookDigests)
	assert.Equal(t, last.Pools["first-dev"].Project, last.Pools["second-dev"].Project)
	for _, owner := range []string{"workflows.first-change", "triggers.first-incoming"} {
		for _, reference := range []struct{ kind, local, sibling string }{
			{"pool", "dev", "second-dev"},
			{"workflow", "change", "second-change"},
		} {
			name, err := last.ResolveHookReference(owner, reference.kind, reference.local)
			require.NoError(t, err)
			assert.Equal(t, "first-"+reference.local, name)
			_, err = last.ResolveHookReference(owner, reference.kind, reference.sibling)
			require.ErrorContains(t, err, "outside")
		}
	}

	saved, err := os.ReadFile(root.LastGood())
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"missing metadata", func(snapshot map[string]any) { delete(snapshot, "metadata") }},
		{"missing instances", func(snapshot map[string]any) { delete(snapshot["metadata"].(map[string]any), "instances") }},
		{"missing manifest", func(snapshot map[string]any) { delete(snapshot["metadata"].(map[string]any), "hook_digests") }},
		{"missing entry digest", func(snapshot map[string]any) {
			delete(snapshot["metadata"].(map[string]any)["hook_digests"].(map[string]any), c.Triggers["first-incoming"].Handler)
		}},
		{"unsupported version", func(snapshot map[string]any) { snapshot["metadata"].(map[string]any)["version"] = 2 }},
		{"unknown metadata field", func(snapshot map[string]any) { snapshot["metadata"].(map[string]any)["unknown"] = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var snapshot map[string]any
			require.NoError(t, yaml.Unmarshal(saved, &snapshot))
			tc.mutate(snapshot)
			data, err := yaml.Marshal(snapshot)
			require.NoError(t, err)
			testutil.WriteFile(t, root.LastGood(), data, 0o600)
			_, err = LoadLastGood(root.LastGood())
			require.Error(t, err)
		})
	}

	flat := *c
	flat.Pack = ""
	legacy, err := yaml.Marshal(&flat)
	require.NoError(t, err)
	testutil.WriteFile(t, root.LastGood(), legacy, 0o600)
	_, err = LoadLastGood(root.LastGood())
	require.ErrorContains(t, err, "metadata")

	// An incomplete accepted manifest cannot replace the previously saved snapshot.
	testutil.WriteFile(t, root.LastGood(), saved, 0o600)
	delete(c.HookDigests, c.Triggers["first-incoming"].Handler)
	require.Error(t, SaveLastGood(root.LastGood(), c))
	unchanged, err := os.ReadFile(root.LastGood())
	require.NoError(t, err)
	assert.Equal(t, saved, unchanged)
}

func TestLastGoodLegacyWithoutHooks(t *testing.T) {
	path := filepath.Join(t.TempDir(), LastGoodName)
	legacy := []byte(hostBase + "pools:\n  dev: {agent: a, dir: /w, prompt: \"first line\\nsecond line\\n\"}\npacks: []\n")
	var definitions map[string]any
	require.NoError(t, yaml.Unmarshal(legacy, &definitions))
	snapshot, err := yaml.Marshal(lastGoodSnapshot{
		Config:   definitions,
		Metadata: &lastGoodMetadata{Version: 1, Instances: []pack.Instance{}},
	})
	require.NoError(t, err)
	for name, data := range map[string][]byte{"flat": legacy, "envelope": snapshot} {
		t.Run(name, func(t *testing.T) {
			testutil.WriteFile(t, path, data, 0o600)
			c, err := LoadLastGood(path)
			require.NoError(t, err)
			assert.Equal(t, "first line\nsecond line\n", c.Pools["dev"].Prompt)
		})
	}
	definitions["packs"] = []any{map[string]any{"path": "missing"}}
	unresolved, err := yaml.Marshal(definitions)
	require.NoError(t, err)
	testutil.WriteFile(t, path, unresolved, 0o600)
	_, err = LoadLastGood(path)
	require.ErrorContains(t, err, "packs")
}
