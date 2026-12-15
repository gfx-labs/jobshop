package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPathRewrite(t *testing.T) {
	rw, err := pathRewrite([]string{"/src/jobshop=/tmp/new"})
	require.NoError(t, err)
	assert.Equal(t, "/tmp/new/packs/operator", rw("/src/jobshop/packs/operator"))
	assert.Equal(t, "/tmp/new", rw("/src/jobshop"))
	assert.Equal(t, "/src/jobshop2/packs/x", rw("/src/jobshop2/packs/x"), "prefix is a path, not a string")
	assert.Equal(t, "packs/x", rw("packs/x"))
	_, err = pathRewrite([]string{"nope"})
	require.Error(t, err)
}

// A pack var removed on the new commit fails the check while the old
// checkout still loads (#261).
func TestConfigCheck(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		p := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	}
	const pack = `package work
projects: js: {}
agents: a: command: "x"
packs: op: {
	path: "."
	prefix: ""
	vars: repo: "/src"
	pools: op: {agent: "a", repo: vars.%s}
}
`
	write("old/op/pack.cue", fmt.Sprintf(pack, "repo"))
	write("new/op/pack.cue", fmt.Sprintf(pack, "jobshop_repo"))
	cfg := filepath.Join(dir, "jobshop.yaml")
	write("jobshop.yaml", "pack: old/op/pack.cue\n")

	assert.Equal(t, 0, Main([]string{"config", "check", "--file", cfg}, nil))
	assert.Equal(t, 1, Main([]string{"config", "check", "--file", cfg, "--replace", filepath.Join(dir, "old") + "=" + filepath.Join(dir, "new")}, nil))
}

func TestConfigResolveCUE(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
		return path
	}
	write("pack.cue", `package work
projects: js: {}
agents: a: command: "echo"
pools: dev: {agent: "a", dir: "/tmp", max_sessions: 2}
`)
	service := write("jobshop.yaml", "pack: pack.cue\n")
	old := stdout
	t.Cleanup(func() { stdout = old })
	resolve := func(file, format string) map[string]any {
		var output bytes.Buffer
		stdout = &output
		require.Equal(t, 0, Main([]string{"config", "resolve", "--file", file, "--format", format}, nil))
		var result map[string]any
		if format == "json" {
			require.NoError(t, json.Unmarshal(output.Bytes(), &result))
		} else {
			// Normalize numeric types through JSON for a format-independent comparison.
			var parsed map[string]any
			require.NoError(t, yaml.Unmarshal(output.Bytes(), &parsed))
			b, err := json.Marshal(parsed)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(b, &result))
		}
		require.NotContains(t, result, "pack")
		require.NotContains(t, result, "packs")
		return result
	}
	before := resolve(service, "json")
	require.Equal(t, before, resolve(service, "yaml"))
	pools, ok := before["pools"].(map[string]any)
	require.True(t, ok)
	dev, ok := pools["dev"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, float64(2), dev["max_sessions"])
	write("pack.cue", `package work
projects: js: {}
agents: a: command: "echo"
pools: dev: {agent: "a", dir: "/tmp", max_sessions: 3}
`)
	require.NotEqual(t, before, resolve(service, "json"), "resolution must read the current CUE pack")
}

func TestInitRootPack(t *testing.T) {
	dir := t.TempDir()
	cmd := initCmd{Dir: dir, Project: "work"}
	require.NoError(t, cmd.Run())
	c, err := config.Load(config.Root{Dir: dir})
	require.NoError(t, err)
	require.Equal(t, "pack.cue", c.Pack)
	require.Equal(t, "work", c.DefaultProject)
	require.Contains(t, c.Projects, "work")
	require.ErrorIs(t, (initCmd{Dir: dir, Project: "other"}).Run(), os.ErrExist)
	c, err = config.Load(config.Root{Dir: dir})
	require.NoError(t, err)
	require.Equal(t, "work", c.DefaultProject)

	// A pre-existing pack must survive, without a dangling new service file.
	dir = t.TempDir()
	pack := filepath.Join(dir, packpkg.FileName)
	require.NoError(t, os.WriteFile(pack, []byte("existing work\n"), 0o600))
	require.ErrorIs(t, (initCmd{Dir: dir, Project: "work"}).Run(), os.ErrExist)
	b, err := os.ReadFile(pack)
	require.NoError(t, err)
	require.Equal(t, "existing work\n", string(b))
	_, err = os.Stat((config.Root{Dir: dir}).Config())
	require.ErrorIs(t, err, os.ErrNotExist)

	// Invalid names must not leave either file behind.
	for _, project := range []string{"bad/name", "", "injected\nprojects: {other: {}}"} {
		dir := t.TempDir()
		require.Error(t, (initCmd{Dir: dir, Project: project}).Run())
		_, err := os.Stat((config.Root{Dir: dir}).Config())
		require.ErrorIs(t, err, os.ErrNotExist)
		_, err = os.Stat(filepath.Join(dir, packpkg.FileName))
		require.ErrorIs(t, err, os.ErrNotExist)
	}
}

// serve must reach the controller when only a pack fails and a last good
// config exists: the controller serves the snapshot (#227, #1128).
func TestServeBadPackWithLastGood(t *testing.T) {
	dir := t.TempDir()
	const host = "projects:\n  js: {}\nagents:\n  a:\n    command: x\n"
	write := func(name, body string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600))
	}
	write(config.FileName, host)
	r := config.Root{Dir: dir}
	c, err := config.Load(r)
	require.NoError(t, err)
	require.NoError(t, config.SaveLastGood(r.LastGood(), c))

	write(config.FileName, host+"pack: missing-pack.cue\n")
	var served bool
	controller := func(context.Context, config.Root, ServeOptions) error {
		served = true
		return nil
	}
	assert.Equal(t, 0, Main([]string{"--root", dir, "serve"}, controller))
	assert.True(t, served, "serve stopped before the controller")

	// Without a snapshot the pack error still stops serve.
	require.NoError(t, os.Remove(r.LastGood()))
	served = false
	assert.NotEqual(t, 0, Main([]string{"--root", dir, "serve"}, controller))
	assert.False(t, served)
}
