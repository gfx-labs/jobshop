package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

func loadRouted(t *testing.T, instances string) *Config {
	t.Helper()
	dir := t.TempDir()
	writePack(t, dir, routedPack+instances, "")
	c, err := LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err)
	return c
}

func TestPackDefaultPrefix(t *testing.T) {
	c := loadRouted(t, `packs: gh: #Pack
packs: gz: #Pack & {prefix: "gz-"}`)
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
	c := loadRouted(t, `packs: gh: #Pack
packs: gz: #Pack & {prefix: "gz-"}`)
	require.NoError(t, c.CheckInstancePool("gz-pr-work", "gz-dev"))
	require.NoError(t, c.CheckInstancePool("pr-work", "dev-sonnet"))
	require.NoError(t, c.CheckInstancePool("gz-pr-work", "host-pool"))
	err := c.CheckInstancePool("gz-pr-work", "dev")
	require.ErrorContains(t, err, `pool "dev" belongs to pack instance`)
	assert.Contains(t, err.Error(), "prefix gz-")
	require.Error(t, c.CheckInstancePool("pr-work", "gz-dev-sonnet"))
}
