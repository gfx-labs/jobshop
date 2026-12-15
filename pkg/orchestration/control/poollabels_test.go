package control_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPoolListLabels (JOB-81): pool.list returns each pool's labels and
// project, and the label filter keeps only matching pools.
func TestPoolListLabels(t *testing.T) {
	root, start := poolRoot(t, "1m")
	cfg := fmt.Sprintf("projects:\n  js: {}\nagents:\n  fake:\n    command: %q\n    args: [fake-agent]\npools:\n"+
		"  dev: {project: js, agent: fake, max_sessions: 1, dir: %q, labels: [review, sonnet]}\n"+
		"  plan: {project: js, agent: fake, max_sessions: 1, dir: %q, labels: [review]}\n"+
		"  bare: {project: js, agent: fake, max_sessions: 1, dir: %q}\n", os.Args[0], root.Dir, root.Dir, root.Dir)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())

	names := func(p rpc.PoolListParams) (map[string][]string, rpc.PoolStatusResult) {
		var st rpc.PoolStatusResult
		require.NoError(t, admin.Call(t.Context(), rpc.MethodPoolList, p, &st))
		out := map[string][]string{}
		for _, s := range st.Pools {
			out[s.Name] = s.Labels
			assert.Equal(t, "js", s.Project)
		}
		return out, st
	}
	all, _ := names(rpc.PoolListParams{})
	assert.Equal(t, map[string][]string{"dev": {"review", "sonnet"}, "plan": {"review"}, "bare": nil}, all)
	got, _ := names(rpc.PoolListParams{Label: []string{"review"}})
	assert.ElementsMatch(t, []string{"dev", "plan"}, keysOf(got))
	got, _ = names(rpc.PoolListParams{Label: []string{"review", "sonnet"}})
	assert.ElementsMatch(t, []string{"dev"}, keysOf(got))
	got, _ = names(rpc.PoolListParams{Label: []string{"nope"}})
	assert.Empty(t, got)
}

func keysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestPoolShowSandbox (JOB-83): pool.show returns the merged sandbox and
// isolation of a pool with the level that set each entry.
func TestPoolShowSandbox(t *testing.T) {
	root, start := poolRoot(t, "1m")
	cfg := fmt.Sprintf(`projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
sandbox_profiles:
  host: {backend: bubblewrap, ro: [/nix/store]}
  egress-deny: {network: pasta, deny: [10.0.0.0/8]}
isolation_profiles:
  mapped: {user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: [jobshop]}}
defaults:
  isolation_by_label:
    - {labels: ["tier:iso"], profiles: [mapped]}
pools:
  iso:
    project: js
    agent: fake
    max_sessions: 1
    dir: %q
    labels: ["tier:iso"]
    sandbox: {profiles: [host, egress-deny], ro: [/extra]}
`, os.Args[0], root.Dir)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())

	var res rpc.PoolShowResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodPoolShow, rpc.PoolShowParams{Pool: "iso"}, &res))
	assert.Equal(t, "iso", res.Pool)
	assert.Equal(t, []string{"tier:iso"}, res.Labels)
	has := func(es []config.MergedEntry, field, value, source string) bool {
		for _, e := range es {
			if e.Field == field && e.Value == value && e.Source == source {
				return true
			}
		}
		return false
	}
	assert.True(t, has(res.Sandbox, "backend", "bubblewrap", "profile host (pool)"), "%v", res.Sandbox)
	assert.True(t, has(res.Sandbox, "ro", "/nix/store", "profile host (pool)"))
	assert.True(t, has(res.Sandbox, "ro", "/extra", "pool"))
	assert.True(t, has(res.Sandbox, "network", "pasta", "profile egress-deny (pool)"))
	assert.True(t, has(res.Sandbox, "deny", "10.0.0.0/8", "profile egress-deny (pool)"))
	require.Len(t, res.Isolation, 1)
	assert.Equal(t, "user", res.Isolation[0].Field)
	assert.Equal(t, `profile mapped (label rule 1 [tier:iso])`, res.Isolation[0].Source)

	err := admin.Call(t.Context(), rpc.MethodPoolShow, rpc.PoolShowParams{Pool: "nope"}, &res)
	require.Error(t, err)
	assert.Contains(t, err.Error(), domain.ErrNotFound.Error())
}

// TestSpawnQuarantine points the pool at a missing repo, as on gasserver
// 2026-11-02 01:32-05:40 (#146): the first spawn quarantines the pool,
// files one escalation, and starts no second session until reload.
func TestSpawnQuarantine(t *testing.T) {
	root, start := poolRootReal(t, "1m")
	missing := filepath.Join(root.Dir, "no-such-repo")
	cfg := fmt.Sprintf("projects:\n  js: {}\nagents:\n  fake:\n    command: %q\n    args: [fake-agent]\npools:\n  dev:\n    project: js\n    agent: fake\n    max_sessions: 1\n    idle_timeout: 1m\n    repo: %q\n", os.Args[0], missing)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	list := func(p rpc.ListParams) []domain.Ticket {
		var out []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, p, &out))
		return out
	}
	status := func() rpc.PoolStatusResult {
		var st rpc.PoolStatusResult
		require.NoError(t, admin.Call(t.Context(), rpc.MethodPoolList, nil, &st))
		return st
	}

	var task domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "t", Pool: "dev"}, &task))
	passEventually(t, root.Dir, func() bool { return status().Quarantined["dev"] != "" }, "pool quarantined")
	assert.Contains(t, status().Quarantined["dev"], "no-such-repo")
	pass(t, root.Dir, 3)
	sessions := list(rpc.ListParams{Kind: domain.KindSession})
	require.Len(t, sessions, 1, "one spawn, no retries")
	assert.Equal(t, "crashed", sessions[0].Resolution)

	esc := list(rpc.ListParams{Label: "needs-human"})
	require.Len(t, esc, 1)
	assert.True(t, strings.HasPrefix(esc[0].Title, "Pool dev quarantined: spawn: pool dev repo "), esc[0].Title)
	assert.Contains(t, string(esc[0].Meta), `"pool":{"name":"dev"`)

	// A second quarantine while the first escalation is open files none.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodPoolUnquarantine, rpc.PoolParams{Pool: "dev"}, nil))
	passEventually(t, root.Dir, func() bool { return len(list(rpc.ListParams{Kind: domain.KindSession})) == 2 }, "second spawn")
	passEventually(t, root.Dir, func() bool { return status().Quarantined["dev"] != "" }, "pool quarantined")
	assert.Len(t, list(rpc.ListParams{Label: "needs-human"}), 1, "escalation deduped per pool")

	// Reload clears it; the fixed config starts a session that does work.
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName),
		fmt.Appendf(nil, "projects:\n  js: {}\nagents:\n  fake:\n    command: %q\n    args: [fake-agent]\npools:\n  dev:\n    project: js\n    agent: fake\n    max_sessions: 1\n    idle_timeout: 1m\n    dir: %q\n", os.Args[0], root.Dir), 0o600))
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReload, struct{}{}, nil))
	assert.Empty(t, status().Quarantined)
	passEventually(t, root.Dir, func() bool {
		var got struct {
			Ticket domain.Ticket `json:"ticket"`
		}
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: task.ID}, &got))
		return got.Ticket.Status == domain.StatusClosed
	}, "fixed pool does the work")
}

// TestSpawnQuarantineAgentMissing: an agent command that is not there is
// permanent too.
func TestSpawnQuarantineAgentMissing(t *testing.T) {
	root, start := poolRootReal(t, "1m")
	cfg := fmt.Sprintf("projects:\n  js: {}\nagents:\n  fake:\n    command: no-such-agent-146\npools:\n  dev:\n    project: js\n    agent: fake\n    max_sessions: 1\n    idle_timeout: 1m\n    dir: %q\n", root.Dir)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "t", Pool: "dev"}, nil))
	var st rpc.PoolStatusResult
	passEventually(t, root.Dir, func() bool {
		require.NoError(t, admin.Call(t.Context(), rpc.MethodPoolList, nil, &st))
		return st.Quarantined["dev"] != ""
	}, "condition not met after supervisor passes")
	assert.Contains(t, st.Quarantined["dev"], "no-such-agent-146")
}
