package pack_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/pack"
)

func write(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	}
}

// assemble reads the service document the way config does, independently of
// the configuration types.
func assemble(t *testing.T, dir string, opts pack.Options) (*pack.Result, map[string]any, error) {
	t.Helper()
	path := filepath.Join(dir, "jobshop.yaml")
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	top, err := pack.DecodeMap(b)
	require.NoError(t, err)
	res, err := pack.Assemble(pack.Input{Path: path, Top: top, Watch: []string{path}}, opts)
	if err != nil {
		return nil, nil, err
	}
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal(res.Document, &doc))
	return res, doc, nil
}

func TestAssembleMergesInstancesWithPrefixAndSources(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"jobshop.yaml":       "pack: pack.cue\nagents:\n  a: {command: x}\npools:\n  gz-dev: {max_sessions: 3}\n",
		"cue.mod/module.cue": "module: \"test.example/assembly@v0\"\nlanguage: version: \"v0.17.0\"\n",
		pack.FileName: `package root
import "test.example/assembly/gh"
packs: plain: gh.#Pack & {prefix: ""}
packs: gz: gh.#Pack & {prefix: "gz-", vars: repo: "o/r"}
pools: "gz-dev": max_sessions: 2
`,
		"gh/pack.cue": `package gh
#Pack: {
    path: "gh"
    prefix: string
    vars: {repo: *"none" | string, dev_pool: "\(prefix)dev"}
    pools: dev: {agent: "a", repo: vars.repo, prompt_file: "dev.md", max_sessions: 1}
    workflows: w: steps: [{id: "s", pool: "{{.dev_pool}}", title: "T {{.issue}}", prompt_file: "step.md"}]
}
`,
		"gh/dev.md":  "repo {{.repo}}\n",
		"gh/step.md": "Work on {{.issue}} in {{.repo}}\n",
	})
	res, doc, err := assemble(t, dir, pack.Options{})
	require.NoError(t, err)

	pools := doc["pools"].(map[string]any)
	assert.Contains(t, pools, "dev")
	assert.Contains(t, pools, "gz-dev")
	assert.Equal(t, "o/r", pools["gz-dev"].(map[string]any)["repo"])
	assert.Equal(t, "repo o/r\n", pools["gz-dev"].(map[string]any)["prompt"])
	assert.EqualValues(t, 3, pools["gz-dev"].(map[string]any)["max_sessions"])

	// Step templates survive for run start, with the concrete CUE vars recorded.
	workflow := doc["workflows"].(map[string]any)["gz-w"].(map[string]any)
	step := workflow["steps"].([]any)[0].(map[string]any)
	assert.Equal(t, "{{.dev_pool}}", step["pool"])
	assert.Equal(t, "T {{.issue}}", step["title"])
	assert.Equal(t, "Work on {{.issue}} in {{.repo}}\n", step["prompt"])
	assert.Equal(t, "gz-dev", workflow["pack_vars"].(map[string]any)["dev_pool"])

	require.Len(t, res.Instances, 2)
	assert.Equal(t, "gz-", res.Instances[0].Prefix)
	assert.Equal(t, []string{"gz-dev"}, res.Instances[0].Pools)
	assert.Equal(t, []string{"instance:gz", "pack:gh"}, res.Instances[0].Labels())

	imported := filepath.Join(dir, "gh", pack.FileName)
	assert.Contains(t, res.Sources["pools.gz-dev"], imported)
	assert.Contains(t, res.Sources["pools.gz-dev"], filepath.Join(dir, pack.FileName))
	assert.Contains(t, res.Sources["pools.gz-dev"], filepath.Join(dir, "jobshop.yaml"))
	assert.Equal(t, []string{filepath.Join(dir, "gh", "dev.md")}, res.Sources["pools.dev.prompt"])
	assert.Contains(t, res.Watch.CUEDirs, filepath.Join(dir, "gh"))
	assert.Contains(t, res.Watch.Files, filepath.Join(dir, "jobshop.yaml"))
	assert.Contains(t, res.Watch.Files, filepath.Join(dir, "gh", "step.md"))
	assert.Empty(t, res.Watch.Dirs, "CUE loading never watches whole asset trees")
	assert.ErrorIs(t, res.Blame(errors.New(imported+": invalid pool")), pack.ErrPack)
	hostErr := errors.New(filepath.Join(dir, "jobshop.yaml") + ": invalid host")
	assert.Same(t, hostErr, res.Blame(hostErr))
}

func TestAssembleKeepsLateVarsAndEscalationVars(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"jobshop.yaml": "pack: pack.cue\n",
		pack.FileName: `package root
packs: p: {
    path: "."
    vars: repo: "o/r"
    pools: dev: prompt_file: "dev.md"
    triggers: t: ticket: body_file: "body.md"
    escalation: prompt: "{{.ticket}} in {{.repo}}"
}
`,
		"dev.md":  "{{.repo}} {{.check_output}} {{.signal}}\n",
		"body.md": "{{.check_output}} {{.signal}}\n",
	})
	_, doc, err := assemble(t, dir, pack.Options{
		LateVars:       map[string]any{"check_output": pack.Placeholder("check_output"), "signal": pack.Placeholder("signal")},
		EscalationVars: []string{"ticket"},
	})
	require.NoError(t, err)
	assert.Equal(t, "o/r {{.check_output}} {{.signal}}\n", doc["pools"].(map[string]any)["p-dev"].(map[string]any)["prompt"])
	ticket := doc["triggers"].(map[string]any)["p-t"].(map[string]any)["ticket"].(map[string]any)
	assert.Equal(t, "{{.check_output}} {{.signal}}\n", ticket["body"])
	assert.Equal(t, "{{.ticket}} in o/r", doc["escalation"].(map[string]any)["prompt"])
}

func TestAssembleCheckLayerNamesThePackFile(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"jobshop.yaml": "pack: pack.cue\n",
		pack.FileName:  "package root\npools: dev: bogus: 1\n",
	})
	_, _, err := assemble(t, dir, pack.Options{CheckLayer: func(m map[string]any, root bool) error {
		assert.True(t, root)
		if _, ok := m["pools"].(map[string]any)["dev"].(map[string]any)["bogus"]; ok {
			return errors.New("unknown key bogus")
		}
		return nil
	}})
	require.ErrorContains(t, err, filepath.Join(dir, pack.FileName))
	require.ErrorContains(t, err, "unknown key bogus")
	assert.ErrorIs(t, err, pack.ErrPack, "a bad pack file is a pack error")
}

func TestAssembleRejectsLegacyPackConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name, service, root, want string
		packError                 bool
	}{
		{"service list", "packs: [{path: old}]\n", "", "service packs lists are no longer supported", false},
		{"empty service list", "packs: []\n", "", "service packs lists are no longer supported", false},
		{"null service list", "packs: null\n", "", "service packs lists are no longer supported", false},
		{"mixed roots", "pack: pack.cue\npacks: [{path: old}]\n", "", "service packs lists are no longer supported", false},
		{"YAML root", "pack: pack.yaml\n", "", "not a CUE file", false},
		{"YML root", "pack: work.yml\n", "", "not a CUE file", false},
		{"directory root", "pack: old\n", "", "not a CUE file", false},
		{"CUE list", "pack: pack.cue\n", "package root\npacks: [{path: \"old\"}]\n", "mapping of named CUE instances", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write(t, dir, map[string]string{"jobshop.yaml": tc.service, pack.FileName: tc.root})
			_, _, err := assemble(t, dir, pack.Options{})
			require.ErrorContains(t, err, tc.want)
			assert.Contains(t, err.Error(), "migration.md")
			assert.Equal(t, tc.packError, errors.Is(err, pack.ErrPack))
		})
	}
}

func TestAssembleErrors(t *testing.T) {
	for _, tc := range []struct {
		name, service, root, want string
		packError                 bool
	}{
		{"empty root", "pack: ''\n", "", "CUE file path is required", false},
		{"non-string root", "pack: [pack.cue]\n", "", "CUE file path is required", false},
		{"missing root", "pack: missing.cue\n", "", "missing.cue", true},
		{"incomplete CUE", "pack: pack.cue\n", "package root\npools: dev: repo: string\n", "incomplete value", true},
		{"bad prefix", "pack: pack.cue\n", "package root\npacks: p: {path: \".\", prefix: \"BAD\"}\n", "must match", true},
		{"missing var", "pack: pack.cue\n", "package root\npacks: p: {path: \".\", pools: dev: prompt_file: \"dev.md\"}\n", `var "nope" is not set`, true},
		{"host pack_vars", "workflows: {w: {pack_vars: {x: 1}}}\n", "", "pack_vars is set by the loader", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write(t, dir, map[string]string{"jobshop.yaml": tc.service, pack.FileName: tc.root, "dev.md": "{{.nope}}"})
			_, _, err := assemble(t, dir, pack.Options{})
			require.ErrorContains(t, err, tc.want)
			assert.Equal(t, tc.packError, errors.Is(err, pack.ErrPack))
		})
	}
}

func TestCheckInstancePool(t *testing.T) {
	instances := []pack.Instance{
		{Path: "gh", Pools: []string{"dev"}, Workflows: []string{"pr-work"}},
		{Path: "gh", Prefix: "gz-", Pools: []string{"gz-dev"}, Workflows: []string{"gz-pr-work"}},
	}
	require.NoError(t, pack.CheckInstancePool(instances, "gz-pr-work", "gz-dev"))
	require.NoError(t, pack.CheckInstancePool(instances, "gz-pr-work", "host-pool"), "a pool no instance declares")
	err := pack.CheckInstancePool(instances, "gz-pr-work", "dev")
	require.ErrorContains(t, err, `pool "dev" belongs to pack instance gh`)
	require.ErrorContains(t, err, "prefix gz-")
}

func TestIgnoredChangeAndPrefix(t *testing.T) {
	for _, p := range []string{"/p/.x.swp", "/p/4913", "/p/x~", "/p/.#x"} {
		assert.True(t, pack.IgnoredChange(p), p)
	}
	assert.False(t, pack.IgnoredChange(filepath.Join("/p", pack.FileName)))
	assert.True(t, pack.ValidPrefix("gz-"))
	assert.False(t, pack.ValidPrefix("Gz"))
}
