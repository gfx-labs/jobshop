package control

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestOperatorGrant (#248): an operator-pool session can call each admin
// method the host-level operator needs across instances; a dev-pool
// session cannot call the granted ones.
func TestOperatorGrant(t *testing.T) {
	t.Parallel()
	// A prefixed repo instance and an operator chat pool with admin grants.
	packs := t.TempDir()
	packFile := filepath.Join(packs, "pack.cue")
	testutil.WriteText(t, packFile, `packs: {
  gh: {
    path: "."
    prefix: "acphost-"
    let V = vars
    vars: {repo: "gfx-labs/acphost", agent: "a"}
    pools: dev: {agent: V.agent, dir: "/tmp"}
    workflows: "pr-work": {
      repo: V.repo
      steps: [{id: "s", pool: "dev", title: "t", prompt: "p"}]
    }
  }
  op: {
    path: "."
    prefix: ""
    vars: agent: "a"
    pools: operator: {
      type: "chat"
      agent: "a"
      dir: "/tmp"
      admin: ["config-reload", "config-show", "session-list", "pool-list", "trigger-list", "attention", "browse"]
    }
  }
}
`)
	c, _ := rulesController(t, fmt.Sprintf(`projects:
  js: {}
agents:
  a: {command: x}
pack: %s
`, packFile))
	ctx := t.Context()
	type call func(context.Context, scope) (any, error)
	granted := map[string]call{
		// The gate only: a full reload needs a running controller.
		"config-reload": func(_ context.Context, sc scope) (any, error) {
			return nil, c.requireGrant(sc, "config-reload", "config reload")
		},
		"config-show": func(ctx context.Context, sc scope) (any, error) { return c.configShow(ctx, sc, struct{}{}) },
		"session-list": func(ctx context.Context, sc scope) (any, error) {
			return c.sessionList(ctx, sc, rpc.SessionListParams{})
		},
		"pool-list":    func(ctx context.Context, sc scope) (any, error) { return c.poolList(ctx, sc, rpc.PoolListParams{}) },
		"trigger-list": func(ctx context.Context, sc scope) (any, error) { return c.triggerList(ctx, sc, struct{}{}) },
		"attention":    func(ctx context.Context, sc scope) (any, error) { return c.attention(ctx, sc, struct{}{}) },
		"browse-scope": func(ctx context.Context, sc scope) (any, error) { return c.browseScope(ctx, sc, struct{}{}) },
	}
	opSc := scope{actor: "js-op", session: "js-op", project: "js", pool: "operator"}
	devSc := scope{actor: "js-dev", session: "js-dev", project: "js", pool: "acphost-dev"}
	for name, f := range granted {
		_, err := f(ctx, opSc)
		require.NoError(t, err, "operator calls %s", name)
		_, err = f(ctx, devSc)
		require.ErrorIs(t, err, rpc.ErrForbidden, "dev cannot call %s", name)
	}
	// Ungranted browse RPCs are rejected before touching providers.
	_, err := c.browseList(ctx, devSc, rpc.BrowseListParams{Provider: rpc.BrowseGitHub, Scope: "gfx-labs/acphost"})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	_, err = c.browseShow(ctx, devSc, rpc.BrowseShowParams{Provider: rpc.BrowseGitHub, Ref: "gfx-labs/acphost#1"})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	_, err = c.browseCatalog(ctx, devSc, rpc.BrowseCatalogParams{Team: "JOB"})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	// Runs need no grant: any session reads them.
	_, err = c.runList(ctx, opSc, rpc.RunListParams{})
	require.NoError(t, err)

	res, err := c.configShow(ctx, opSc, struct{}{})
	require.NoError(t, err)
	inst := res.(rpc.ConfigShowResult).Instances
	require.Len(t, inst, 2)
	assert.Equal(t, "acphost-", inst[0].Prefix)
	assert.Contains(t, inst[0].Workflows, "acphost-pr-work")
	assert.Equal(t, "gfx-labs/acphost", inst[0].Vars["repo"])
}
