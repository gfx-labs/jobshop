package control

import (
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A journaled plan applies only while its callback's references still
// resolve inside the scope its run accepted. Moving a pool to another pack
// instance, same name and project, revokes it for an unapplied plan.
func TestHookPreparedPlanRespectsRevokedInstanceScope(t *testing.T) {
	t.Parallel()
	root := config.Root{Dir: t.TempDir()}
	write := func(name, body string) {
		t.Helper()
		path := filepath.Join(root.Dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	}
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
	cfg, err := config.Load(root)
	require.NoError(t, err)
	accepted, err := newLiveConfig(cfg, root)
	require.NoError(t, err)
	db, err := sqlite.Open(t.Context(), root.DB(), sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	c := &Controller{store: db, root: root, live: new(atomic.Pointer[liveConfig])}
	c.live.Store(accepted)
	params := rpc.RunStartParams{Workflow: "work"}
	rp, err := c.planRun(t.Context(), accepted.cfg, scope{admin: true}, params)
	require.NoError(t, err)
	graph, err := c.buildRun(accepted.cfg, rp, params, nil, "")
	require.NoError(t, err)
	created, err := db.Apply(t.Context(), "test", graph)
	require.NoError(t, err)
	run := created[0]
	fields, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	in := hooks.Invocation{
		Run: run.ID, RunInput: &hooks.Run{ID: run.ID, Workflow: "work", Project: "js", State: domain.RunRunning},
		ReadSet: map[string]int64{run.ID: run.Revision}, Entry: fields.Automation.OnStart, Digest: fields.Automation.Digest,
		Actions: []automation.Action{{Kind: "start_step", ID: "work", Pool: "dev", Prompt: "work"}},
	}
	planned, err := c.planHookActions(t.Context(), accepted, "plan", in, accepted.hooks[in.Entry], nil)
	require.NoError(t, err)
	in.Plan = &planned

	unscoped := *fields.Automation
	unscoped.Scope = nil
	assert.ErrorContains(t, checkPlannedTargets(accepted.cfg, in, &unscoped), "accepted reference scope", "a scoped pin without its scope fails closed")

	write("one/pack.cue", "package one\n#Pack: {path: \"one\", prefix: \"\"\n"+workflow+"}\n")
	write("two/pack.cue", "package two\n#Pack: {path: \"two\", prefix: \"\"\n"+pool+"}\n")
	moved, err := config.Load(root)
	require.NoError(t, err)
	current, err := newLiveConfig(moved, root)
	require.NoError(t, err)
	c.live.Store(current)
	require.Error(t, c.applyPlannedHook(t.Context(), "plan", in), "a prepared graph must not apply a now cross-instance step")
	children, err := store.Children(t.Context(), db, run.ID)
	require.NoError(t, err)
	assert.Empty(t, children)
}

// A run2 run that lost its accepted scope runs no callback code and applies
// nothing, even a finish with no references; its pin also names its instance.
func TestHookRunWithoutAcceptedScopeFailsClosed(t *testing.T) {
	t.Parallel()
	root := config.Root{Dir: t.TempDir()}
	write := func(name, body string) {
		t.Helper()
		path := filepath.Join(root.Dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	}
	pack := `workflows: work: {project: "js", pin_callbacks: true, on_start: "hooks.star:begin", on_step_completed: "hooks.star:completed"}` + "\n"
	write("one/pack.cue", "package one\n#Pack: {path: \"one\", prefix: \"\"\n"+pack+"}\n")
	write("one/hooks.star", "def begin(run):\n    return [finish_run(outcome=\"done\")]\ndef completed(run, step):\n    return []\n")
	load := func(work string) *liveConfig {
		write("jobshop.yaml", "pack: pack.cue\nprojects: {js: {}}\nagents: {fake: {command: \"false\"}}\n")
		write("cue.mod/module.cue", `module: "jobshop.test/scopes@v0"
language: version: "v0.17.0"`)
		write("pack.cue", work)
		cfg, err := config.Load(root)
		require.NoError(t, err)
		lc, err := newLiveConfig(cfg, root)
		require.NoError(t, err)
		return lc
	}
	// Same script, selectors and roots, but no instance bounds its references.
	hostLevel := load(`workflows: work: {project: "js", pin_callbacks: true, on_start: "one/hooks.star:begin", on_step_completed: "one/hooks.star:completed"}`)
	accepted := load(`package scopes
import onepack "jobshop.test/scopes/one"
packs: one: onepack.#Pack`)
	require.NotEqual(t, accepted.cfg.HookRunPins["work"], hostLevel.cfg.HookRunPins["work"], "moving a workflow out of its instance changes its run pin")

	db, err := sqlite.Open(t.Context(), root.DB(), sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	c := &Controller{store: db, root: root, live: new(atomic.Pointer[liveConfig])}
	c.live.Store(accepted)
	params := rpc.RunStartParams{Workflow: "work"}
	rp, err := c.planRun(t.Context(), accepted.cfg, scope{admin: true}, params)
	require.NoError(t, err)
	graph, err := c.buildRun(accepted.cfg, rp, params, nil, "")
	require.NoError(t, err)
	created, err := db.Apply(t.Context(), "test", graph)
	require.NoError(t, err)
	run := created[0]
	fields, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	require.True(t, hooks.ScopedRunPin(fields.Automation.Digest))
	in := hooks.Invocation{
		Run: run.ID, RunInput: &hooks.Run{ID: run.ID, Workflow: "work", Project: "js", State: domain.RunRunning},
		Entry: fields.Automation.OnStart, Digest: fields.Automation.Digest,
		Actions: []automation.Action{{Kind: "finish_run", Outcome: "done"}},
	}
	in.ReadSet = map[string]int64{run.ID: run.Revision}
	planned, err := c.planHookActions(t.Context(), accepted, "plan", in, accepted.hooks[in.Entry], nil)
	require.NoError(t, err, "the recorded scope admits a finish")
	in.Plan = &planned

	fields.Automation.Scope = nil
	data, err := json.Marshal(fields)
	require.NoError(t, err)
	run, err = db.Update(t.Context(), "test", run.ID, store.Update{Fields: data, IfRevision: run.Revision})
	require.NoError(t, err)
	in.ReadSet = map[string]int64{run.ID: run.Revision}

	_, err = hookHost{c}.AdmitHook(t.Context(), accepted.runtime, in)
	assert.ErrorContains(t, err, "accepted reference scope", "execute")
	_, err = c.planHookActions(t.Context(), accepted, "plan", in, accepted.hooks[in.Entry], nil)
	assert.ErrorContains(t, err, "accepted reference scope", "commit")
	assert.ErrorContains(t, c.applyPlannedHook(t.Context(), "plan", in), "accepted reference scope", "prepared apply")
	_, err = c.resumeHook(t.Context(), "test", run, fields)
	assert.ErrorContains(t, err, "accepted reference scope", "resume")
	after, err := db.Get(t.Context(), run.ID)
	require.NoError(t, err)
	assert.NotEqual(t, domain.StatusClosed, after.Status)
}

// A callback-started static run is checked too: a retry pool that moved to
// another project since planning keeps the prepared graph from applying.
func TestHookPreparedStaticChildRejectsRetryProjectDrift(t *testing.T) {
	t.Parallel()
	root := config.Root{Dir: t.TempDir()}
	write := func(name, body string) {
		t.Helper()
		path := filepath.Join(root.Dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	}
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
	cfg, err := config.Load(root)
	require.NoError(t, err)
	accepted, err := newLiveConfig(cfg, root)
	require.NoError(t, err)
	db, err := sqlite.Open(t.Context(), root.DB(), sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	c := &Controller{store: db, root: root, live: new(atomic.Pointer[liveConfig])}
	c.live.Store(accepted)
	params := rpc.RunStartParams{Workflow: "work"}
	rp, err := c.planRun(t.Context(), accepted.cfg, scope{admin: true}, params)
	require.NoError(t, err)
	graph, err := c.buildRun(accepted.cfg, rp, params, nil, "")
	require.NoError(t, err)
	created, err := db.Apply(t.Context(), "test", graph)
	require.NoError(t, err)
	run := created[0]
	fields, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	in := hooks.Invocation{
		Run: run.ID, RunInput: &hooks.Run{ID: run.ID, Workflow: "work", Project: "js", State: domain.RunRunning},
		ReadSet: map[string]int64{run.ID: run.Revision}, Entry: fields.Automation.OnStart, Digest: fields.Automation.Digest,
		Actions: []automation.Action{{Kind: "start_run", Workflow: "child", Key: "child"}},
	}
	plans, err := c.prepareHookRuns(t.Context(), accepted, in)
	require.NoError(t, err)
	planned, err := c.planHookActions(t.Context(), accepted, "plan", in, accepted.hooks[in.Entry], plans)
	require.NoError(t, err)
	in.Plan = &planned

	write("one/pack.cue", pack("other"))
	moved, err := config.Load(root)
	require.NoError(t, err)
	current, err := newLiveConfig(moved, root)
	require.NoError(t, err)
	c.live.Store(current)
	assert.ErrorContains(t, c.applyPlannedHook(t.Context(), "plan", in), "planned pool retry changed")
	_, err = store.OpenRun(t.Context(), db, "child", "child")
	assert.ErrorIs(t, err, domain.ErrNotFound, "no child run may be written")
}

func TestHookURLControllerConfiguration(t *testing.T) {
	t.Parallel()
	c, _, _ := subController(t)
	secret := []byte("topsecret")
	require.NoError(t, os.WriteFile(filepath.Join(c.root.Dir, "sec"), secret, 0o600))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !hmac.Equal([]byte(r.Header.Get("X-Jobshop-Signature-256")), []byte(hookSignature(secret, body))) {
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, `{"decision":"deny","reason":"remote says no"}`)
	}))
	t.Cleanup(srv.Close)
	cfg := *c.config()
	cfg.Hooks = []config.Hook{{On: config.HookAction, URL: srv.URL, SecretFile: config.SecretPath("sec")}}
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	got := c.runHooks(t.Context(), c.config(), hooks.GuardEvent{On: config.HookAction, Action: "push"})
	assert.Equal(t, hooks.Answer{Decision: domain.GuardDeny, Reason: "remote says no"}, got)
}

// TestHookSandboxed (#810): a hook for an event of a sandboxed pool runs
// in that pool's bubblewrap sandbox through proc.Start, so it cannot read
// a file outside its mounts; the same hook with no pool can.
func TestHookSandboxed(t *testing.T) {
	if err := exec.Command("bwrap", "--ro-bind", "/", "/", "--unshare-pid", "--dev", "/dev", "--proc", "/proc", "--", "true").Run(); err != nil {
		t.Skipf("bwrap does not work here: %v", err)
	}
	t.Parallel()
	dir := t.TempDir()
	secret := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(secret, []byte("s3cret"), 0o600))
	cfgYAML := fmt.Sprintf(`projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %q, sandbox: {backend: bubblewrap, ro: %s}}
hooks:
  - on: action
    command: 'if cat %s >/dev/null 2>&1; then r=read; else r=hidden; fi; echo "{\"decision\":\"deny\",\"reason\":\"$r\"}"'
`, dir, "[/nix/store, /etc, /run/current-system, /bin, /usr/bin, /lib, /lib64, /usr/lib, /usr/lib64]", secret)
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte(cfgYAML), 0o600))
	root := config.Root{Dir: dir}
	cfg, err := config.Load(root)
	require.NoError(t, err)
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	live := new(atomic.Pointer[liveConfig])
	live.Store(lc)
	exe, err := os.Executable()
	require.NoError(t, err)
	c := &Controller{root: root, live: live, opt: Options{HostExe: exe}, log: slog.New(slog.DiscardHandler)}
	c.ctx = t.Context()

	run := func(pool string) hooks.Answer {
		return c.runHooks(context.Background(), c.config(), hooks.GuardEvent{On: config.HookAction, Action: "push", Pool: pool})
	}
	a := run("dev")
	assert.Equal(t, "hidden", a.Reason, "sandboxed hook cannot read the secret")
	a = run("")
	assert.Equal(t, "read", a.Reason, "no pool: unsandboxed, reads it")
}

func TestHookAcceptedManifestBindsAuthority(t *testing.T) {
	t.Parallel()
	changes := map[string]func(*testing.T, config.Root, *config.Config){
		"selector": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			w := cfg.Workflows["demo-dynamic"]
			w.OnStart = strings.TrimSuffix(w.OnStart, ":begin") + ":alternate"
			cfg.Workflows["demo-dynamic"] = w
		},
		"owner": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			cfg.Workflows["other"] = cfg.Workflows["demo-dynamic"]
			delete(cfg.Workflows, "demo-dynamic")
		},
		"instance": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			cfg.Instances[0].Pools = append(cfg.Instances[0].Pools, "sibling-dev")
		},
		"grant": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			cfg.Automation.Shell = true
		},
		"credential": func(t *testing.T, root config.Root, _ *config.Config) {
			require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "credential"), []byte("rotated"), 0o600))
		},
		"source": func(t *testing.T, root config.Root, _ *config.Config) {
			path := filepath.Join(root.Dir, "pack", "hooks.star")
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, append(data, []byte("\n# changed\n")...), 0o600))
		},
		"asset_root": func(t *testing.T, root config.Root, _ *config.Config) {
			path := filepath.Join(root.Dir, "pack")
			require.NoError(t, os.Rename(path, path+"-original"))
			require.NoError(t, os.Mkdir(path+"-replacement", 0o700))
			data, err := os.ReadFile(filepath.Join(path+"-original", "hooks.star"))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(path+"-replacement", "hooks.star"), data, 0o600))
			require.NoError(t, os.Symlink(path+"-replacement", path))
		},
		"root": nil,
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			root := config.Root{Dir: t.TempDir()}
			require.NoError(t, os.Mkdir(filepath.Join(root.Dir, "pack"), 0o700))
			host := `projects: {js: {}}
agents: {fake: {command: "false"}}
pack: pack.cue
automation:
  credentials:
    api:
      origins: [https://example.com]
      header: X-API-Key
      secret: credential
`
			pack := `packs: demo: {
path: "pack"
pools: dev: {project: "js", agent: "fake", max_sessions: 0, dir: "."}
workflows: dynamic: {
 project: "js"
 on_start: "hooks.star:begin"
 on_step_completed: "hooks.star:completed"
}
}`
			script := "def begin(run):\n    return []\ndef alternate(run):\n    return []\ndef completed(run, step):\n    return []\n"
			require.NoError(t, os.WriteFile(root.Config(), []byte(host), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "pack.cue"), []byte(pack), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "pack", "hooks.star"), []byte(script), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "credential"), []byte("accepted"), 0o600))
			cfg, err := config.Load(root)
			require.NoError(t, err)
			accepted, err := newLiveConfig(cfg, root)
			require.NoError(t, err)
			require.NoError(t, config.SaveLastGood(root.LastGood(), accepted.cfg))
			saved, err := config.LoadLastGood(root.LastGood())
			require.NoError(t, err)
			_, err = newLiveConfig(saved, root)
			require.NoError(t, err, "unchanged accepted metadata must survive the real envelope")
			if change != nil {
				change(t, root, saved)
			}
			if name == "root" {
				newRoot := config.Root{Dir: t.TempDir()}
				require.NoError(t, os.WriteFile(filepath.Join(newRoot.Dir, "credential"), []byte("accepted"), 0o600))
				root = newRoot
			}
			_, err = newLiveConfig(saved, root)
			require.ErrorContains(t, err, "accepted hook manifest changed")
		})
	}
}

type hookChildReads struct {
	store.Store
	batches      []int
	points       []string
	pointFailure string
	batchFails   bool
}

var errHookChildRead = errors.New("child read failed")

func (s *hookChildReads) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if len(f.ParentIDs) > 0 {
		s.batches = append(s.batches, len(f.ParentIDs))
		if s.batchFails {
			return nil, errHookChildRead
		}
	}
	if f.ParentID != "" {
		s.points = append(s.points, f.ParentID)
		if f.ParentID == s.pointFailure {
			return nil, errHookChildRead
		}
	}
	return s.Store.List(ctx, f)
}

func hookFixtureTicket(t *testing.T, s store.Store, kind domain.Kind, parent string, fields any) domain.Ticket {
	t.Helper()
	b, e := json.Marshal(fields)
	require.NoError(t, e)
	ticket, e := store.Create(t.Context(), s, "controller", store.NewTicket{Project: "js", Title: "fixture", Kind: kind, ParentID: parent, Fields: b})
	require.NoError(t, e)
	return ticket
}

func pendingHookInvocations(t *testing.T, s store.Store) []hooks.Invocation {
	t.Helper()
	col, e := s.Collection(t.Context(), store.CollectionSpec{Name: "hook_invocations", Index: []store.Field{{Name: "run", Path: "run"}, {Name: "trigger", Path: "trigger"}, {Name: "event", Path: "event.delivery"}}})
	require.NoError(t, e)
	rs, e := col.List(t.Context(), store.RecordFilter{States: []string{"pending"}, Limit: store.NoLimit})
	require.NoError(t, e)
	out := make([]hooks.Invocation, 0, len(rs))
	for _, r := range rs {
		var h hooks.Invocation
		require.NoError(t, json.Unmarshal(r.Value, &h))
		out = append(out, h)
	}
	return out
}

func TestEnqueueRunHookSnapshotsBatched(t *testing.T) {
	t.Parallel()
	c, clock, _ := subController(t)
	ctx := t.Context()
	s := &hookChildReads{Store: c.store}
	c.store = s
	runs := []domain.Ticket{}
	var expectedFirst, expectedSecond, note domain.Ticket
	for i := range 34 {
		clock.advance(time.Second)
		run := hookFixtureTicket(t, s, domain.KindRun, "", domain.RunFields{State: domain.RunRunning, Workflow: "w", Key: fmt.Sprint(i), Automation: &domain.RunAutomation{Digest: "digest", Version: 1, OnStepCompleted: "complete"}})
		runs = append(runs, run)
		if i != 0 && i != 33 {
			continue
		}
		// Create later before earlier and include a non-step child in the read set.
		later := hookFixtureTicket(t, s, domain.KindStep, run.ID, domain.StepFields{Run: run.ID, Step: "later", Index: 2})
		earlier := hookFixtureTicket(t, s, domain.KindStep, run.ID, domain.StepFields{Run: run.ID, Step: "earlier", Index: 1})
		later, e := store.Close(ctx, s, "controller", later.ID, nil, "done")
		require.NoError(t, e)
		earlier, e = store.Close(ctx, s, "controller", earlier.ID, nil, "done")
		require.NoError(t, e)
		if i == 0 {
			expectedFirst, expectedSecond = earlier, later
			note = hookFixtureTicket(t, s, domain.KindTask, run.ID, nil)
		}
	}
	require.NoError(t, c.enqueueRunHooks(ctx))
	assert.Equal(t, []int{32, 2}, s.batches)
	assert.Empty(t, s.points)
	hs := pendingHookInvocations(t, s)
	require.Len(t, hs, 2)
	first := hs[0]
	if first.Run != runs[0].ID {
		first = hs[1]
	}
	require.Equal(t, runs[0].ID, first.Run)
	assert.Equal(t, expectedFirst.ID, first.Step)
	assert.Equal(t, map[string]int64{runs[0].ID: runs[0].Revision, expectedFirst.ID: expectedFirst.Revision, expectedSecond.ID: expectedSecond.Revision, note.ID: note.Revision}, first.ReadSet)
	require.Len(t, first.RunInput.Steps, 2)
	assert.Equal(t, expectedFirst.ID, first.RunInput.Steps[0].TicketID)
	assert.Equal(t, expectedSecond.ID, first.RunInput.Steps[1].TicketID)
	require.NoError(t, c.enqueueRunHooks(ctx))
	assert.Len(t, pendingHookInvocations(t, s), 2, "repeat offers retain the same keys")

	title := "changed after snapshot"
	_, err := s.Update(ctx, "controller", note.ID, store.Update{Title: &title})
	require.NoError(t, err)
	state, err := (hookHost{c}).AdmitHook(ctx, nil, first)
	require.NoError(t, err)
	assert.Equal(t, "superseded", state, "a changed non-step child also invalidates the snapshot")
}

func TestEnqueueRunHookBatchFailurePreservesOffers(t *testing.T) {
	t.Parallel()
	c, clock, _ := subController(t)
	s := &hookChildReads{Store: c.store, batchFails: true}
	c.store = s
	var runs []domain.Ticket
	for i := range 3 {
		clock.advance(time.Second)
		runs = append(runs, hookFixtureTicket(t, s, domain.KindRun, "", domain.RunFields{State: domain.RunRunning, Workflow: "w", Key: fmt.Sprint(i), Automation: &domain.RunAutomation{Digest: "digest", OnStart: "start"}}))
	}
	s.pointFailure = runs[1].ID
	require.ErrorIs(t, c.enqueueRunHooks(t.Context()), errHookChildRead)
	assert.Equal(t, []int{3}, s.batches)
	assert.Equal(t, []string{runs[0].ID, runs[1].ID}, s.points)
	hs := pendingHookInvocations(t, s)
	require.Len(t, hs, 1)
	assert.Equal(t, runs[0].ID, hs[0].Run)
}
