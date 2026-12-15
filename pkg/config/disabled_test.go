package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const disabledPack = `
#Pack: {
    path: "."
    prefix: ""
    vars: {pool_on: *true | bool, wf_on: *true | bool, tr_on: *true | bool}
    let V = vars
    pools: dev: {enabled: V.pool_on, agent: "a", dir: "/w"}
    workflows: flow: {enabled: V.wf_on, steps: [{id: "one", pool: "dev", title: "t", prompt: "p"}]}
    triggers: kick: {enabled: V.tr_on, when: cron: "0 * * * *", run: {workflow: "flow", key: "k"}}
}
`

func loadDisabled(t *testing.T, vars, extra string) (*Config, error) {
	t.Helper()
	dir := t.TempDir()
	writePack(t, dir, disabledPack+"\npacks: p: #Pack & {vars: "+vars+"}\n", extra)
	return LoadFile(filepath.Join(dir, FileName))
}

func TestPackEnabled(t *testing.T) {
	c, err := loadDisabled(t, "{}", "")
	require.NoError(t, err)
	assert.Contains(t, c.Pools, "dev")
	assert.Contains(t, c.Workflows, "flow")
	assert.Contains(t, c.Triggers, "kick")
	assert.Empty(t, c.Disabled)

	c, err = loadDisabled(t, "{pool_on: false, wf_on: false, tr_on: false}", "")
	require.NoError(t, err)
	assert.Empty(t, c.Pools)
	assert.Empty(t, c.Workflows)
	assert.Empty(t, c.Triggers)
	assert.Equal(t, Disabled{Pools: []string{"dev"}, Workflows: []string{"flow"}, Triggers: []string{"kick"}}, c.Disabled)

	_, err = loadDisabled(t, "{tr_on: false}", "workflows:\n  flow:\n    enabled: false\n")
	require.NoError(t, err)
}

func TestPackDisabledRefs(t *testing.T) {
	_, err := loadDisabled(t, "{wf_on: false}", "")
	require.ErrorContains(t, err, "trigger kick: run: workflow flow is disabled")
	_, err = loadDisabled(t, "{pool_on: false, tr_on: false}", "")
	require.ErrorContains(t, err, "workflow flow: step one: pool dev is disabled")
	_, err = loadDisabled(t, "{pool_on: false, wf_on: false, tr_on: false}", "hooks:\n  - {on: claim, command: x, pools: [dev]}\n")
	require.ErrorContains(t, err, "hooks[0]: pool dev is disabled")
}

func TestPackDisabledValidated(t *testing.T) {
	_, err := loadDisabled(t, "{pool_on: false, wf_on: false, tr_on: false}", "pools:\n  dev:\n    agent: nosuch\n")
	require.ErrorContains(t, err, "nosuch")
}
