package control_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The action hook answers from the event: push to main is denied, merge
// asks a human, comment is allowed by empty output, and "crash" exits 2.
// The claim hook refuses tickets titled "forbidden".
const hookYAML = `projects:
  js: {}
agents:
  fake:
    command: false
pools:
  dev:
    agent: fake
    dir: %[1]q
hooks:
  - on: action
    command: |
      ev=$(cat); echo "$ev" >> events.jsonl
      case "$ev" in
        *'"target":"main"'*) echo '{"decision":"deny","reason":"no pushes to main"}' ;;
        *'"action":"merge"'*) echo '{"decision":"ask_human","reason":"merges need a human"}' ;;
        *'"action":"crash"'*) exit 2 ;;
      esac
  - on: claim
    pools: [dev]
    command: |
      grep -q '"title":"forbidden"' && echo '{"decision":"deny","reason":"not this one"}' || true
`

func TestGuardHooks(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, hookYAML, dir), 0o600))
	root := config.Root{Dir: dir}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })

	admin := dial(t, root.AdminSocket())
	var bad, good domain.Ticket
	p0, p1 := 0, 1
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "forbidden", Pool: "dev", Priority: &p0}, &bad))
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "fine", Pool: "dev", Priority: &p1}, &good))
	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &sess))
	s := dial(t, sess.Socket)

	// Claim: the hook refuses the first pick, which is deferred; the next
	// claim gets the other ticket.
	err = s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden)
	assert.Contains(t, err.Error(), "not this one")
	err = s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: bad.ID}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden, "claim by id runs the hook too")
	var cl rpc.ClaimResult
	require.NoError(t, s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{}, &cl))
	assert.Equal(t, good.ID, cl.Ticket.ID)
	require.NoError(t, s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{}, &cl), "resuming held work skips the hook")

	guard := func(action, target string) rpc.GuardResult {
		var r rpc.GuardResult
		require.NoError(t, s.Call(ctx, rpc.MethodGuard, rpc.GuardParams{Action: action, Target: target}, &r))
		return r
	}
	assert.Equal(t, domain.GuardAllow, guard("comment", "").Decision)
	r := guard("push", "main")
	assert.Equal(t, domain.GuardDeny, r.Decision)
	assert.Equal(t, "no pushes to main", r.Reason)
	r = guard("crash", "")
	assert.Equal(t, domain.GuardDeny, r.Decision, "fail closed")
	assert.Contains(t, r.Reason, "exited 2")

	// ask_human files one needs-human ticket and reads it back.
	r = guard("merge", "pr/1")
	require.Equal(t, domain.GuardAskHuman, r.Decision)
	require.NotEmpty(t, r.Ticket)
	again := guard("merge", "pr/1")
	assert.Equal(t, r.Ticket, again.Ticket, "one ticket per action and target")
	assert.Equal(t, domain.GuardAskHuman, again.Decision)
	var ask domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketShow, rpc.IDParams{ID: r.Ticket}, &struct {
		Ticket *domain.Ticket `json:"ticket"`
	}{&ask}))
	assert.Equal(t, []string{"needs-human"}, ask.Labels)
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: r.Ticket}, nil))
	assert.Equal(t, domain.GuardAllow, guard("merge", "pr/1").Decision, "closed done approves")

	r = guard("merge", "pr/2")
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: r.Ticket, Resolution: "wontfix"}, nil))
	assert.Equal(t, domain.GuardDeny, guard("merge", "pr/2").Decision, "closed otherwise refuses")

	events, err := os.ReadFile(filepath.Join(dir, "events.jsonl"))
	require.NoError(t, err)
	assert.Contains(t, string(events), `"session":"`+sess.Ticket.ID+`"`)
	assert.Contains(t, string(events), `"ticket":{"id":"`+good.ID+`"`)
}

func TestGuardNoHooks(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte("projects:\n  js: {}\n"), 0o600))
	root := config.Root{Dir: dir}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	admin := dial(t, root.AdminSocket())
	var r rpc.GuardResult
	require.NoError(t, admin.Call(ctx, rpc.MethodGuard, rpc.GuardParams{Action: "push"}, &r))
	assert.Equal(t, domain.GuardAllow, r.Decision)
}

// A run whose last step closed done went needs_human and its escalation
// said "a step failed at its retry limit" (#1246). These tests cover the
// cause (a pack var added after the run started), the escalation text for
// a callback failure, and resume re-running the completion callback.

// lastStepHooks starts step a; completing a starts b from a prompt file.
const lastStepHooks = `def begin(run):
    return [start_step(id="a",pool="dev",prompt="first")]
def completed(run, step):
    if step.id == "a":
        return [start_step(id="b",pool="dev",prompt_file="next.md",needs=["a"])]
    return [finish_run(outcome="done")]
def handle(event, args):
    return []
`

// addPackDefault gives the test pack a var default, as a pack deploy that
// adds a var does (pool_prefix in #1239), and reloads.
func addPackDefault(t *testing.T, c *controltest.Controller, dir, name, value string) {
	t.Helper()
	path := filepath.Join(dir, "pack.cue")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, []byte(strings.Replace(string(data), "vars: {}", fmt.Sprintf("vars: {%s: %q}", name, value), 1)), 0o600))
	c.Call(rpc.MethodReload, struct{}{}, nil)
}

// A prompt file that uses a pack var added after the run started renders
// with the live value: the run keeps going instead of escalating with
// `var "x" is not set` once its last step closes done.
func TestHookPromptUsesPackVarAddedAfterStart(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, lastStepHooks)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "next.md"), []byte("pool {{.added}}dev"), 0o600))
	c := controltest.Start(t, root, control.Options{})
	id, first := startOpenRun(t, c)
	_, had := runFieldsOf(t, c, id).Inputs["added"]
	require.False(t, had, "the run must start without the var")

	addPackDefault(t, c, root.Dir, "added", "ops-")
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: first.ID}, nil)
	c.PassUntil(func() bool {
		return len(hookRun(t, c, id).Steps) == 2 || runFieldsOf(t, c, id).State != domain.RunRunning
	}, "completion callback did not run")
	require.Equal(t, domain.RunRunning, runFieldsOf(t, c, id).State, "comments: %v", commentsOf(t, c, id))
	assert.Equal(t, "pool ops-dev", hookRun(t, c, id).Steps[1].Body)
	assert.Empty(t, escalations(t, c.Admin, id))
}

// A completion callback that fails after every step closed done files an
// escalation naming the callback error, not a step at its retry limit.
// Resume after the fix runs the callback again and the run finishes.
func TestHookFailureEscalationNamesError(t *testing.T) {
	t.Parallel()
	const fixed = `def begin(run):
    return [start_step(id="a",pool="dev",prompt="first")]
def completed(run, step):
    return [finish_run(outcome="done")]
def handle(event, args):
    return []
`
	broken := strings.Replace(fixed, `    return [finish_run(outcome="done")]`, `    fail("post-merge setup broke")`, 1)
	root := hookTestRoot(t, broken)
	c := controltest.Start(t, root, control.Options{})
	id, first := startOpenRun(t, c)
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: first.ID}, nil)
	c.PassUntil(func() bool { return len(escalations(t, c.Admin, id)) == 1 }, "failed callback did not escalate")

	f := runFieldsOf(t, c, id)
	assert.Equal(t, domain.RunNeedsHuman, f.State)
	assert.Contains(t, f.HookError, "post-merge setup broke")
	esc := escalations(t, c.Admin, id)[0]
	assert.Contains(t, esc.Body, "needs a human: its workflow callback failed:")
	assert.Contains(t, esc.Body, "post-merge setup broke")
	assert.NotContains(t, esc.Body, "retry limit")

	// Resuming before the fix fails again: a new escalation round, with
	// the same error, replaces the first.
	c.Call(rpc.MethodRunResume, rpc.RunResumeParams{ID: id}, nil)
	c.PassUntil(func() bool { return len(escalations(t, c.Admin, id)) == 2 }, "second failure did not escalate again")
	assert.Equal(t, 2, runFieldsOf(t, c, id).Escalations)

	deploy(t, c, root, fixed)
	c.Call(rpc.MethodRunResume, rpc.RunResumeParams{ID: id}, nil)
	c.PassUntil(func() bool { return hookRun(t, c, id).Run.Status == domain.StatusClosed }, "resumed run did not finish")
	assert.Empty(t, runFieldsOf(t, c, id).HookError, "a resumed run drops the hook error")
	for _, e := range escalations(t, c.Admin, id) {
		assert.Equal(t, domain.StatusClosed, e.Status, "escalation %s settles with the run", e.ID)
	}
}

// A needs_human callback run whose steps all finished and that has no
// failed invocation to retry still resumes: the last step's completion
// callback runs again.
func TestHookResumeRerunsCompletionWhenStepsDone(t *testing.T) {
	t.Parallel()
	const waiting = `def begin(run):
    return [start_step(id="a",pool="dev",prompt="first")]
def completed(run, step):
    return []
def handle(event, args):
    return []
`
	root := hookTestRoot(t, waiting)
	c := controltest.Start(t, root, control.Options{})
	id, first := startOpenRun(t, c)
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: first.ID}, nil)
	c.PassUntil(func() bool { _, ok := runFieldsOf(t, c, id).Automation.Completed[first.ID]; return ok }, "completion not recorded")

	// Held for a human with nothing failed, as a lost invocation record
	// leaves it.
	run := hookRun(t, c, id).Run
	f := runFieldsOf(t, c, id)
	f.State = domain.RunNeedsHuman
	b, err := json.Marshal(f)
	require.NoError(t, err)
	c.Call(rpc.MethodTicketUpdate, rpc.UpdateParams{ID: id, Fields: b, IfRevision: run.Revision}, nil)

	deploy(t, c, root, strings.Replace(waiting, "def completed(run, step):\n    return []", "def completed(run, step):\n    return [finish_run(outcome=\"done\")]", 1))
	c.Call(rpc.MethodRunResume, rpc.RunResumeParams{ID: id}, nil)
	c.PassUntil(func() bool { return hookRun(t, c, id).Run.Status == domain.StatusClosed }, "resume did not re-run the completion callback")
	assert.Equal(t, 1, countContaining(commentsOf(t, c, id), "on_step_completed runs again for "+first.ID))
}

func TestHookAuditPublicProjectionSurvivesCredentialRotation(t *testing.T) {
	t.Parallel()
	for _, recoveredState := range []string{"done", "failed"} {
		t.Run(recoveredState, func(t *testing.T) {
			t.Parallel()
			testHookAuditCredentialRotation(t, recoveredState)
		})
	}
}

func testHookAuditCredentialRotation(t *testing.T, recoveredState string) {
	t.Helper()
	const hostSecret = "host-credential-for-public-audit-test"
	const callerPassword = "caller-password-must-stay-private"
	const responsePassword = "response-password-must-stay-private"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"padding": strings.Repeat("a", 12<<10), "echo": hostSecret, "nested": map[string]any{"password": responsePassword}})
	}))
	defer server.Close()
	root := hookTestRoot(t, `def begin(run):
    response = http.get(run.inputs["url"])
    print("diagnostic " + run.inputs["host"])
    return result(actions=[start_step(id="work",pool="dev",prompt="work " + run.inputs["host"],inputs={"normal":run.inputs["host"],"nested":{"api_key":run.inputs["password"]},"body":response.json()})], output={"normal":run.inputs["host"],"body":response.json()})
def completed(run, step):
    return []
def handle(event, args):
    return []
`)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "credential"), []byte(hostSecret), 0o600))
	// The rotated manifest must reject the prepared graph, which only a
	// pinned workflow does (JOB-188).
	pinCallbacks(t, root)
	data, err := os.ReadFile(root.Config())
	require.NoError(t, err)
	grants := fmt.Sprintf("automation:\n  http: true\n  credentials:\n    api:\n      origins: [%q]\n      header: X-API-Key\n      secret: credential\n", server.URL)
	require.NoError(t, os.WriteFile(root.Config(), append(data, []byte(grants)...), 0o600))
	c := controltest.Start(t, root, control.Options{})
	var run rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic", Inputs: map[string]any{"url": server.URL, "host": hostSecret, "password": callerPassword}}, &run)
	var records []store.Record
	c.PassUntil(func() bool {
		c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{Run: run.Run.ID}, &records)
		return len(records) == 1 && records[0].State == "done"
	}, "hook did not finish")
	assert.Empty(t, records[0].Holder)
	assert.True(t, records[0].LeaseUntil.IsZero())
	assert.NotContains(t, string(records[0].Value), `"actions"`)
	attemptCount := 1
	check := func() {
		t.Helper()
		var audit rpc.AutomationResult
		c.Call(rpc.MethodAutomationShow, rpc.IDParams{ID: records[0].Key}, &audit)
		encoded, err := json.Marshal(audit)
		require.NoError(t, err)
		assert.Contains(t, string(encoded), `"result_metadata"`)
		assert.Contains(t, string(encoded), `"result_output"`)
		for _, private := range []string{hostSecret, callerPassword, responsePassword, `"plan"`, `"read_set"`, `"run_input"`, `"step_input"`, `"input_digest"`, `"input"`} {
			assert.NotContains(t, string(encoded), private)
		}
		require.Len(t, audit.Attempts, attemptCount)
		require.Len(t, audit.Calls, 1)
		assert.Less(t, len(encoded), 32<<10)
		var value any
		require.NoError(t, json.Unmarshal(encoded, &value))
		artifacts := map[string]bool{}
		var walk func(any)
		walk = func(value any) {
			switch v := value.(type) {
			case map[string]any:
				if path, ok := v["artifact"].(string); ok {
					require.True(t, filepath.IsLocal(path))
					artifacts[path] = true
				}
				for _, item := range v {
					walk(item)
				}
			case []any:
				for _, item := range v {
					walk(item)
				}
			}
		}
		walk(value)
		require.NotEmpty(t, artifacts)
		for path := range artifacts {
			artifact, err := os.ReadFile(filepath.Join(root.Dir, path))
			require.NoError(t, err)
			for _, private := range []string{hostSecret, callerPassword, responsePassword} {
				assert.NotContains(t, string(artifact), private)
			}
			assert.Contains(t, string(artifact), "[REDACTED]")
			info, err := os.Stat(filepath.Join(root.Dir, path))
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
		}
	}
	check()
	c.Stop()
	// Restore the actual prepared journal to model a crash before its terminal acknowledgment.
	db, err := sqlite.Open(t.Context(), root.DB(), sqlite.Options{})
	require.NoError(t, err)
	invocations, err := db.Collection(t.Context(), store.CollectionSpec{Name: "hook_invocations", Index: []store.Field{{Name: "run", Path: "run"}, {Name: "trigger", Path: "trigger"}, {Name: "event", Path: "event.delivery"}}})
	require.NoError(t, err)
	prepared, err := invocations.Get(t.Context(), records[0].Key)
	require.NoError(t, err)
	prepared.State, prepared.Holder, prepared.LeaseUntil = "planned", "", time.Time{}
	_, err = invocations.Update(t.Context(), prepared)
	require.NoError(t, err)
	if recoveredState == "failed" {
		// Without an applied marker, the rotated manifest must reject this prepared graph.
		ticket, err := db.Get(t.Context(), run.Run.ID)
		require.NoError(t, err)
		fields, err := domain.DecodeFields[domain.RunFields](ticket)
		require.NoError(t, err)
		fields.Automation.Applied = nil
		encoded, err := json.Marshal(fields)
		require.NoError(t, err)
		_, err = db.Update(t.Context(), "test", ticket.ID, store.Update{Fields: encoded, IfRevision: ticket.Revision})
		require.NoError(t, err)
	}
	require.NoError(t, db.Close())
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "credential"), []byte("rotated-credential"), 0o600))
	c = controltest.Start(t, root, control.Options{})
	c.PassUntil(func() bool {
		c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{Run: run.Run.ID}, &records)
		if len(records) != 1 || records[0].State != recoveredState {
			return false
		}
		var audit rpc.AutomationResult
		c.Call(rpc.MethodAutomationShow, rpc.IDParams{ID: records[0].Key}, &audit)
		return len(audit.Attempts) == 2 && audit.Attempts[1].State == recoveredState
	}, "prepared invocation did not recover")
	attemptCount = 2
	check()
	assert.Len(t, hookRun(t, c, run.Run.ID).Steps, 1)
}

func TestHookColdFallbackVerifiesAcceptedManifest(t *testing.T) {
	t.Parallel()
	const script = `def begin(run):
    return []
def completed(run, step):
    return []
def handle(event, args):
    return []
`
	root := hookTestRoot(t, script)
	c := controltest.Start(t, root, control.Options{})
	c.Stop()
	packPath := filepath.Join(root.Dir, "pack.cue")
	pack, err := os.ReadFile(packPath)
	require.NoError(t, err)
	broken := strings.Replace(string(pack), strconv.Quote(root.Dir), "future_binary_var", 1)
	require.NoError(t, os.WriteFile(packPath, []byte(broken), 0o600))
	c = controltest.Start(t, root, control.Options{})
	var attention rpc.AttentionResult
	c.Call(rpc.MethodAttention, struct{}{}, &attention)
	require.NotEmpty(t, attention.Items)
	c.Stop()
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "hooks.star"), []byte(script+"\n# source drift\n"), 0o600))
	ctx, cancel := context.WithTimeout(t.Context(), controltest.DialWait)
	defer cancel()
	err = control.Run(ctx, root, control.Options{})
	require.ErrorContains(t, err, "accepted hook manifest changed")
}

func TestHookPublicInventoryIsBoundedBeyondOnePage(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return []
def completed(run, step):
    return []
def handle(event, args):
    return []
`)
	c := controltest.Start(t, root, control.Options{})
	var run rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic", Key: "0"}, &run)
	c.PassUntil(func() bool {
		fields, err := domain.DecodeFields[domain.RunFields](hookRun(t, c, run.Run.ID).Run)
		require.NoError(t, err)
		return fields.Automation.Version == 1
	}, "workflow callbacks did not finish")
	c.Stop()
	// More invocations than one page, copied from the real one in the
	// store: starting 105 runs over RPC took 14s under -race (JOB-117).
	seedStore(t, root, func(st store.Store) {
		invocations, err := st.Collection(t.Context(), store.CollectionSpec{Name: "hook_invocations", Index: []store.Field{{Name: "run", Path: "run"}, {Name: "trigger", Path: "trigger"}, {Name: "event", Path: "event.delivery"}}})
		require.NoError(t, err)
		done, err := invocations.List(t.Context(), store.RecordFilter{})
		require.NoError(t, err)
		require.Len(t, done, 1)
		for i := 1; i < 105; i++ {
			_, created, err := invocations.Put(t.Context(), store.Record{Key: fmt.Sprintf("%s-%d", done[0].Key, i), State: done[0].State, Value: done[0].Value})
			require.NoError(t, err)
			require.True(t, created)
		}
	})
	c = controltest.Start(t, root, control.Options{})
	var records []store.Record
	c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{}, &records)
	assert.Len(t, records, 50)
	c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{Limit: 100000}, &records)
	assert.Len(t, records, 100)
}

// fieldsRoot is hookTestRoot with resources and a second pool, for
// start_step fields that mirror workflow step fields (JOB-182).
func fieldsRoot(t *testing.T, script string) config.Root {
	t.Helper()
	root := controltest.NewRoot(t, `pack: pack.cue
projects: {js: {}}
agents: {fake: {command: "false"}}
resources:
  emu: {max: 1}
  pr: {keyed: true}
  flagship: {max: 1}
`)
	pack := `packs: test: {
path: "."
prefix: ""
vars: {}
pools: {
  dev: {
    project: "js"
    agent: "fake"
    max_sessions: 0
    dir: "$ROOT"
  }
  big: {
    project: "js"
    agent: "fake"
    max_sessions: 0
    dir: "$ROOT"
  }
}
workflows: {
  dynamic: {
    project: "js"
    on_start: "hooks.star:begin"
    on_step_completed: "hooks.star:completed"
  }
}
}
`
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "pack.cue"), []byte(strings.ReplaceAll(pack, "$ROOT", root.Dir)), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "hooks.star"), []byte(script), 0o600))
	_, err := config.Load(root)
	require.NoError(t, err)
	return root
}

func hookStep(t *testing.T, c *controltest.Controller, run, name string) domain.Ticket {
	t.Helper()
	for _, s := range hookRun(t, c, run).Steps {
		if stepFields(t, s).Step == name {
			return s
		}
	}
	t.Fatalf("run %s has no step %s", run, name)
	return domain.Ticket{}
}

// TestHookStepNeedsResourcesWaitsOnCap: a Starlark-started step with
// needs_resources is held by the cap like a workflow step (#400): with the
// one emu slot claimed, the second step is not ready until the first closes.
func TestHookStepNeedsResourcesWaitsOnCap(t *testing.T) {
	t.Parallel()
	root := fieldsRoot(t, `def begin(run):
    return [
        start_step(id="first", pool="dev", prompt="one", needs_resources=["emu", "pr:acme#1"]),
        start_step(id="second", pool="dev", prompt="two", needs_resources=["emu"]),
    ]
def completed(run, step):
    return []
`)
	c := controltest.Start(t, root, control.Options{})
	var started rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic"}, &started)
	c.PassUntil(func() bool { return len(hookRun(t, c, started.Run.ID).Steps) == 2 }, "steps not created")
	first, second := hookStep(t, c, started.Run.ID, "first"), hookStep(t, c, started.Run.ID, "second")
	assert.Equal(t, []string{"emu", "pr:acme#1"}, stepFields(t, first).Resources)

	ready := func() []string {
		var ts []domain.Ticket
		c.Call(rpc.MethodReady, rpc.ReadyParams{Project: "js"}, &ts)
		var ids []string
		for _, x := range ts {
			ids = append(ids, x.ID)
		}
		return ids
	}
	assert.ElementsMatch(t, []string{first.ID, second.ID}, ready(), "both free before a claim")
	c.Call(rpc.MethodClaim, rpc.ClaimParams{ID: first.ID, Holder: "s1"}, nil)
	assert.Empty(t, ready(), "emu (max 1) is held by first")
	waits := hookRun(t, c, started.Run.ID).Waits
	require.Len(t, waits, 1)
	assert.Equal(t, second.ID, waits[0].Ticket)
	assert.Equal(t, "emu", waits[0].Key)
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: first.ID, Resolution: "done"}, nil)
	assert.Equal(t, []string{second.ID}, ready(), "closing first frees the slot")
}

// TestHookStepResourceErrors: an unknown or wrongly shaped resource key
// fails the whole batch, as it fails a workflow start.
func TestHookStepResourceErrors(t *testing.T) {
	t.Parallel()
	for name, call := range map[string]string{
		"unknown": `start_step(id="a", pool="dev", prompt="x", needs_resources=["nope"])`,
		"keyed":   `start_step(id="a", pool="dev", prompt="x", needs_resources=["pr"])`,
		"counted": `start_step(id="a", pool="dev", prompt="x", needs_resources=["emu:1"])`,
		"placed":  `start_step(id="a", prompt="x", placement={"required": ["nope"], "options": [{"pool": "dev"}]})`,
		"pool":    `start_step(id="a", prompt="x", placement={"options": [{"pool": "missing"}]})`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := fieldsRoot(t, "def begin(run):\n    return "+call+"\ndef completed(run, step):\n    return []\n")
			c := controltest.Start(t, root, control.Options{})
			var started rpc.RunResult
			c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic"}, &started)
			c.PassUntil(func() bool {
				f, err := domain.DecodeFields[domain.RunFields](hookRun(t, c, started.Run.ID).Run)
				require.NoError(t, err)
				return f.State == domain.RunNeedsHuman
			}, "invalid step did not fail the batch")
			assert.Empty(t, hookRun(t, c, started.Run.ID).Steps)
		})
	}
}

// TestHookStepPlacement: placement starts the step on its top option and
// the controller falls back to the lower one once prefer_for has passed
// with the top option's resource held (#409).
func TestHookStepPlacement(t *testing.T) {
	t.Parallel()
	root := fieldsRoot(t, `def begin(run):
    return [
        start_step(id="hog", pool="big", prompt="hold flagship", needs_resources=["flagship"]),
        start_step(id="placed", prompt="work", placement={
            "required": ["pr:acme#1"],
            "prefer_for": "10m",
            "options": [{"pool": "dev", "weight": 10}, {"pool": "big", "resources": ["flagship"], "weight": 100}],
        }),
    ]
def completed(run, step):
    return []
`)
	c := controltest.Start(t, root, control.Options{})
	var started rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic"}, &started)
	c.PassUntil(func() bool { return len(hookRun(t, c, started.Run.ID).Steps) == 2 }, "steps not created")
	hog := hookStep(t, c, started.Run.ID, "hog")
	placed := hookStep(t, c, started.Run.ID, "placed")
	assert.Equal(t, "big", placed.Pool, "starts on the highest weight, not the first listed")
	sf := stepFields(t, placed)
	require.Len(t, sf.Placement.Options, 2)
	assert.Equal(t, []string{"pr:acme#1", "flagship"}, sf.Placement.Options[0].Resources)
	assert.Equal(t, []string{"pr:acme#1"}, sf.Placement.Options[1].Resources)
	assert.Equal(t, (10 * time.Minute).Milliseconds(), sf.Placement.PreferMS)

	c.Call(rpc.MethodClaim, rpc.ClaimParams{ID: hog.ID, Holder: "s1"}, nil)
	c.Pass(2)
	assert.Equal(t, "big", hookStep(t, c, started.Run.ID, "placed").Pool, "holds out during prefer_for")
	c.Clock.Advance(11 * time.Minute)
	c.PassUntil(func() bool { return hookStep(t, c, started.Run.ID, "placed").Pool == "dev" }, "falls back after prefer_for")
	assert.True(t, stepFields(t, hookStep(t, c, started.Run.ID, "placed")).Placement.Fallback())
}

// TestHookStepReviewFields: max_review_rounds and on_request_changes reach
// the step, and an explicit on_request_changes beats the previous step.
func TestHookStepReviewFields(t *testing.T) {
	t.Parallel()
	root := fieldsRoot(t, `def begin(run):
    return [
        start_step(id="impl", pool="dev", prompt="impl"),
        start_step(id="lint", pool="dev", prompt="lint", needs=["impl"]),
        start_step(id="review", pool="big", prompt="review", needs=["impl", "lint"],
                   on_request_changes="impl", max_review_rounds=1),
    ]
def completed(run, step):
    return []
`)
	c := controltest.Start(t, root, control.Options{})
	var started rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic"}, &started)
	c.PassUntil(func() bool { return len(hookRun(t, c, started.Run.ID).Steps) == 3 }, "steps not created")
	review := stepFields(t, hookStep(t, c, started.Run.ID, "review"))
	assert.Equal(t, "impl", review.OnRequestChanges, "explicit target, not the previous step lint")
	require.NotNil(t, review.MaxReviewRounds)
	assert.Equal(t, 1, review.ReviewRoundLimit())
	lint := stepFields(t, hookStep(t, c, started.Run.ID, "lint"))
	assert.Equal(t, "impl", lint.OnRequestChanges, "default stays the previous step")
	assert.Nil(t, lint.MaxReviewRounds)
}

// TestHookScriptStepRetryAfter: a script step that returns
// result(not_yet=True) is deferred by its retry_after without a failure.
func TestHookScriptStepRetryAfter(t *testing.T) {
	t.Parallel()
	root := fieldsRoot(t, `def begin(run):
    return start_step(id="poll", pool="dev", script=poll, retry_after="30m", retries=0)

def poll(run, step):
    return result(not_yet=True)

def completed(run, step):
    return []
`)
	c := controltest.Start(t, root, control.Options{})
	var started rpc.RunResult
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "dynamic"}, &started)
	c.PassUntil(func() bool {
		for _, s := range hookRun(t, c, started.Run.ID).Steps {
			if stepFields(t, s).Result == "not_yet" && s.Status == domain.StatusOpen {
				return true
			}
		}
		return false
	}, "script step did not report not_yet")
	step := hookStep(t, c, started.Run.ID, "poll")
	sf := stepFields(t, step)
	assert.Equal(t, "30m", sf.RetryAfter)
	assert.Zero(t, sf.Failures, "not yet is not a failure")
	assert.Equal(t, domain.StatusOpen, step.Status)
	assert.Equal(t, controltest.Epoch.Add(30*time.Minute), step.DeferUntil.UTC(), "deferred by retry_after, not the 1m default")
}
