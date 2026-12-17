package control

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Pure scan signal/trigger engine tests live in pkg/orchestration/triggers.
// These tests cover controller-level wiring between pool quarantine,
// preflight, trigger findings, and attention.

func TestScanPoolQuarantined(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	assert.Empty(t, findingKeys(t, c))
	for range scaleplan.PoolCrashLimit {
		c.poolCrashed("dev", "")
	}
	assert.Equal(t, []string{"scan:pool_quarantined:dev@20261102T081500Z"}, findingKeys(t, c))
}

// TestPoolPauseNamesSpawnError (JOB-27): a crash-loop pause carries the
// last session error and the failed preflight checks into attention and
// the finding detail.
func TestPoolPauseNamesSpawnError(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, strings.Replace(scanYAML, "dev: {agent: fake, dir: %[1]q}",
		"dev: {agent: fake, dir: %[1]q, sandbox: {backend: bubblewrap, network: pasta}}", 1))
	c.opt.Preflight = func(host.Spec, ...host.PreflightOption) (host.PreflightReport, error) {
		return host.PreflightReport{Checks: []host.PreflightCheck{
			{Name: "sandbox.bwrap", OK: true},
			{Name: "network.nft", Reason: "nft not found", Hint: "install nftables"},
		}}, nil
	}
	spawnErr := `sandbox: deny: exec: "nft": executable file not found`
	for range scaleplan.PoolCrashLimit {
		c.poolCrashed("dev", spawnErr)
	}
	found, err := c.triggerEngine().Detect(t.Context(), c.config(), c.config().Triggers["scan"], nil)
	require.NoError(t, err)
	require.Len(t, found, 1)
	assert.Contains(t, found[0].Detail, spawnErr)
	assert.Contains(t, found[0].Detail, "FAIL network.nft: nft not found")
	assert.Contains(t, found[0].Detail, "fix: install nftables")
	assert.NotContains(t, found[0].Detail, "sandbox.bwrap", "passing checks are left out")

	items, err := c.conversations().AttentionItems(t.Context(), c.config())
	require.NoError(t, err)
	var pool []rpc.AttentionItem
	for _, it := range items {
		if it.Kind == rpc.AttentionPool {
			pool = append(pool, it)
		}
	}
	require.Len(t, pool, 1)
	assert.Equal(t, "dev", pool[0].ID)
	assert.Contains(t, pool[0].Title, spawnErr)
	assert.Contains(t, pool[0].Summary, spawnErr)

	c.sched.Unquarantine("dev")
	items, err = c.conversations().AttentionItems(t.Context(), c.config())
	require.NoError(t, err)
	for _, it := range items {
		assert.NotEqual(t, rpc.AttentionPool, it.Kind)
	}
}
