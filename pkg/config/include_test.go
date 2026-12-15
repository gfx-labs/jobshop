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
	assert.Equal(t, "1h", c.Attention.ResourceWait)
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
