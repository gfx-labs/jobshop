package control

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func hookPackRoot(t *testing.T) (config.Root, func(string, string)) {
	t.Helper()
	root := config.Root{Dir: t.TempDir()}
	write := func(name, body string) {
		t.Helper()
		path := filepath.Join(root.Dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		testutil.WriteText(t, path, body)
	}
	return root, write
}

func loadHookPack(t *testing.T, root config.Root) *liveConfig {
	t.Helper()
	accepted, err := newLiveConfig(loadConfig(t, root), root)
	require.NoError(t, err)
	return accepted
}

func startHookRun(t *testing.T, root config.Root, accepted *liveConfig) (*Controller, domain.Ticket, domain.RunFields) {
	t.Helper()
	db, err := sqlite.Open(t.Context(), root.DB(), sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	c := &Controller{store: db, root: root, live: new(atomic.Pointer[liveConfig])}
	c.live.Store(accepted)
	params := rpc.RunStartParams{Workflow: "work"}
	rp, err := c.runService().PlanRun(t.Context(), accepted.cfg, rpc.Whoami{Admin: true}, params)
	require.NoError(t, err)
	graph, err := c.runService().BuildRun(accepted.cfg, rp, nil, "")
	require.NoError(t, err)
	created, err := db.Apply(t.Context(), "test", graph)
	require.NoError(t, err)
	run := created[0]
	fields, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	return c, run, fields
}

// Stop at the journal boundary to exercise replay under a later configuration.
func stagedHook(t *testing.T, c *Controller, rt *hooks.Runtime, in hooks.Invocation) hooks.Invocation {
	t.Helper()
	stop := errors.New("stop before apply")
	planned, err := hookHost{c}.CommitHook(t.Context(), rt, "plan", in, func(hooks.Invocation) error { return stop })
	require.ErrorIs(t, err, stop)
	require.NotNil(t, planned.Plan)
	return planned
}

// A journaled plan applies only while its callback's references still
// resolve inside the scope its run accepted. Moving a pool to another pack
// instance, same name and project, revokes it for an unapplied plan.
func TestHookPreparedPlanRespectsRevokedInstanceScope(t *testing.T) {
	t.Parallel()
	root, write := hookPackRoot(t)
	write("jobshop.yaml", "pack: pack.cue\nprojects: {js: {}}\nagents: {fake: {command: \"false\"}}\n")
	write("cue.mod/module.cue", `module: "jobshop.test/scopes@v0"
language: version: "v0.17.0"`)
	write("pack.cue", `package scopes
import (
 onepack "jobshop.test/scopes/one"
 twopack "jobshop.test/scopes/two"
)
packs: {one: onepack.#Pack, two: twopack.#Pack}`)
	pool := `pools: dev: {project: "js", agent: "fake", max_sessions: 0, dir: "."}` + "\n"
	workflow := `workflows: work: {project: "js", pin_callbacks: true, on_start: "hooks.star:begin", on_step_completed: "hooks.star:completed"}` + "\n"
	write("one/pack.cue", "package one\n#Pack: {path: \"one\", prefix: \"\"\n"+pool+workflow+"}\n")
	write("two/pack.cue", `package two
#Pack: {path: "two", prefix: "", pools: {}}`)
	write("one/hooks.star", "def begin(run):\n    return [start_step(id=\"work\",pool=\"dev\",prompt=\"work\")]\ndef completed(run, step):\n    return []\n")
	accepted := loadHookPack(t, root)
	c, run, fields := startHookRun(t, root, accepted)
	in := hooks.Invocation{
		Run: run.ID, RunInput: &hooks.Run{ID: run.ID, Workflow: "work", Project: "js", State: domain.RunRunning},
		ReadSet: map[string]int64{run.ID: run.Revision}, Entry: fields.Automation.OnStart, Digest: fields.Automation.Digest,
		Actions: []automation.Action{{Kind: "start_step", ID: "work", Pool: "dev", Prompt: "work"}},
	}
	in = stagedHook(t, c, accepted.runtime, in)

	unscoped := *fields.Automation
	unscoped.Scope = nil
	assert.ErrorContains(t, accepted.runtime.CheckPlan(t.Context(), c.store, in, &unscoped), "accepted reference scope", "a scoped pin without its scope fails closed")

	write("one/pack.cue", "package one\n#Pack: {path: \"one\", prefix: \"\"\n"+workflow+"}\n")
	write("two/pack.cue", "package two\n#Pack: {path: \"two\", prefix: \"\"\n"+pool+"}\n")
	c.live.Store(loadHookPack(t, root))
	require.Error(t, hookHost{c}.ApplyHookPlan(t.Context(), "plan", in), "a prepared graph must not apply a now cross-instance step")
	children := mustChildren(t, c, run.ID)
	assert.Empty(t, children)
}

// A run2 run that lost its accepted scope runs no callback code and applies
// nothing, even a finish with no references; its pin also names its instance.
func TestHookRunWithoutAcceptedScopeFailsClosed(t *testing.T) {
	t.Parallel()
	root, write := hookPackRoot(t)
	pack := `workflows: work: {project: "js", pin_callbacks: true, on_start: "hooks.star:begin", on_step_completed: "hooks.star:completed"}` + "\n"
	write("one/pack.cue", "package one\n#Pack: {path: \"one\", prefix: \"\"\n"+pack+"}\n")
	write("one/hooks.star", "def begin(run):\n    return [finish_run(outcome=\"done\")]\ndef completed(run, step):\n    return []\n")
	load := func(work string) *liveConfig {
		write("jobshop.yaml", "pack: pack.cue\nprojects: {js: {}}\nagents: {fake: {command: \"false\"}}\n")
		write("cue.mod/module.cue", `module: "jobshop.test/scopes@v0"
language: version: "v0.17.0"`)
		write("pack.cue", work)
		return loadHookPack(t, root)
	}
	// Same script, selectors and roots, but no instance bounds its references.
	hostLevel := load(`workflows: work: {project: "js", pin_callbacks: true, on_start: "one/hooks.star:begin", on_step_completed: "one/hooks.star:completed"}`)
	accepted := load(`package scopes
import onepack "jobshop.test/scopes/one"
packs: one: onepack.#Pack`)
	require.NotEqual(t, accepted.cfg.HookRunPins["work"], hostLevel.cfg.HookRunPins["work"], "moving a workflow out of its instance changes its run pin")

	c, run, fields := startHookRun(t, root, accepted)
	require.True(t, hooks.ScopedRunPin(fields.Automation.Digest))
	in := hooks.Invocation{
		Run: run.ID, RunInput: &hooks.Run{ID: run.ID, Workflow: "work", Project: "js", State: domain.RunRunning},
		Entry: fields.Automation.OnStart, Digest: fields.Automation.Digest,
		Actions: []automation.Action{{Kind: "finish_run", Outcome: "done"}},
	}
	in.ReadSet = map[string]int64{run.ID: run.Revision}
	in = stagedHook(t, c, accepted.runtime, in)

	fields.Automation.Scope = nil
	data, err := json.Marshal(fields)
	require.NoError(t, err)
	run, err = c.store.Update(t.Context(), "test", run.ID, store.Update{Fields: data, IfRevision: run.Revision})
	require.NoError(t, err)
	in.ReadSet = map[string]int64{run.ID: run.Revision}

	_, err = hookHost{c}.AdmitHook(t.Context(), accepted.runtime, in)
	assert.ErrorContains(t, err, "accepted reference scope", "execute")
	_, err = hookHost{c}.CommitHook(t.Context(), accepted.runtime, "plan", in, func(hooks.Invocation) error { return errors.New("unexpected plan") })
	assert.ErrorContains(t, err, "accepted reference scope", "commit")
	assert.ErrorContains(t, hookHost{c}.ApplyHookPlan(t.Context(), "plan", in), "accepted reference scope", "prepared apply")
	_, err = c.resumeHook(t.Context(), "test", run, fields)
	assert.ErrorContains(t, err, "accepted reference scope", "resume")
	after := mustGet(t, c, run.ID)
	assert.NotEqual(t, domain.StatusClosed, after.Status)
}

// A callback-started static run is checked too: a retry pool that moved to
// another project since planning keeps the prepared graph from applying.
func TestHookPreparedStaticChildRejectsRetryProjectDrift(t *testing.T) {
	t.Parallel()
	root, write := hookPackRoot(t)
	write("jobshop.yaml", "pack: pack.cue\nprojects: {js: {}, other: {}}\ndefault_project: js\nagents: {fake: {command: \"false\"}}\n")
	write("cue.mod/module.cue", `module: "jobshop.test/scopes@v0"
language: version: "v0.17.0"`)
	write("pack.cue", `package scopes
import onepack "jobshop.test/scopes/one"
packs: one: onepack.#Pack`)
	pack := func(retryProject string) string {
		return `package one
#Pack: {
path: "one"
prefix: ""
pools: {
 dev: {project: "js", agent: "fake", max_sessions: 0, dir: "."}
 retry: {project: "` + retryProject + `", agent: "fake", max_sessions: 0, dir: "."}
}
workflows: {
 work: {project: "js", pin_callbacks: true, on_start: "hooks.star:begin", on_step_completed: "hooks.star:completed"}
 child: {steps: [{id: "work", pool: "dev", retry_pool: "retry", title: "work", prompt: "work"}]}
}
}`
	}
	write("one/pack.cue", pack("js"))
	write("one/hooks.star", "def begin(run):\n    return [start_run(workflow=\"child\",key=\"child\")]\ndef completed(run, step):\n    return []\n")
	accepted := loadHookPack(t, root)
	c, run, fields := startHookRun(t, root, accepted)
	in := hooks.Invocation{
		Run: run.ID, RunInput: &hooks.Run{ID: run.ID, Workflow: "work", Project: "js", State: domain.RunRunning},
		ReadSet: map[string]int64{run.ID: run.Revision}, Entry: fields.Automation.OnStart, Digest: fields.Automation.Digest,
		Actions: []automation.Action{{Kind: "start_run", Workflow: "child", Key: "child"}},
	}
	in = stagedHook(t, c, accepted.runtime, in)

	write("one/pack.cue", pack("other"))
	c.live.Store(loadHookPack(t, root))
	assert.ErrorContains(t, hookHost{c}.ApplyHookPlan(t.Context(), "plan", in), "planned pool retry changed")
	_, err := store.OpenRun(t.Context(), c.store, "child", "child")
	assert.ErrorIs(t, err, domain.ErrNotFound, "no child run may be written")
}
