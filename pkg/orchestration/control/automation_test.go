package control_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const dynamicWorkflow = `workflows: {
  dynamic: {
    project: "js"
    on_start: "hooks.star:begin"
    on_step_completed: "hooks.star:completed"
  }
}
`

func loadHookRoot(t *testing.T, root config.Root, pack, script string) config.Root {
	t.Helper()
	testutil.WriteText(t, filepath.Join(root.Dir, "pack.cue"), strings.ReplaceAll(pack, "$ROOT", root.Dir))
	testutil.WriteText(t, filepath.Join(root.Dir, "hooks.star"), script)
	_, err := config.Load(root)
	require.NoError(t, err)
	return root
}

func hookTestRoot(t *testing.T, script string) config.Root {
	t.Helper()
	root := newConfig().pack("pack.cue").noopAgent().root(t)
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
}
` + dynamicWorkflow + `triggers: {
  custom: {
    on: [{"source": "generic", "event": "tasks"}]
    handler: "hooks.star:handle"
  }
}
}
`
	return loadHookRoot(t, root, pack, script)
}

// pinCallbacks sets pin_callbacks on the test root's dynamic workflow
// (JOB-188), for tests of the pinned behaviour.
func pinCallbacks(t *testing.T, root config.Root) {
	t.Helper()
	patchFile(t, filepath.Join(root.Dir, "pack.cue"), "    on_start: \"hooks.star:begin\"\n", "    pin_callbacks: true\n    on_start: \"hooks.star:begin\"\n")
}

func openGenericSpool(t *testing.T, root config.Root) func(c *controltest.Controller, id, payload string) {
	t.Helper()
	spoolPath := filepath.Join(root.Dir, "events.db")
	spool, err := ingest.OpenSpool(t.Context(), spoolPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = spool.Close() })
	endpoint := config.IngestEndpoint{Name: "tasks", Source: "generic", Map: config.IngestMap{Kind: "event"}}
	return func(c *controltest.Controller, id, payload string) {
		t.Helper()
		_, err := ingest.Put(t.Context(), spool, endpoint, id, "", []byte(payload), controltest.Epoch)
		require.NoError(t, err)
		c.Call(rpc.MethodIngestDrain, rpc.IngestDrainParams{Spool: spoolPath}, nil)
	}
}

func listAutomation(c *controltest.Controller, p rpc.AutomationListParams) []store.Record {
	var records []store.Record
	c.Call(rpc.MethodAutomationList, p, &records)
	return records
}

func showAutomation(c *controltest.Controller, id string) rpc.AutomationResult {
	var res rpc.AutomationResult
	c.Call(rpc.MethodAutomationShow, rpc.IDParams{ID: id}, &res)
	return res
}

func waitRunState(t *testing.T, c *controltest.Controller, id, want, msg string) {
	t.Helper()
	c.PassUntil(func() bool { return runState(t, showRun(t, c.Admin, id)) == want }, msg)
}

func waitRunClosed(t *testing.T, c *controltest.Controller, id, msg string) {
	t.Helper()
	c.PassUntil(func() bool { return showRun(t, c.Admin, id).Run.Status == domain.StatusClosed }, msg)
}

func TestHookCapabilitiesOutsideControllerLocksAndCancelDiscardsActions(t *testing.T) {
	t.Parallel()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = w.Write([]byte(`{"route":"small"}`))
	}))
	defer server.Close()
	defer unblock()
	root := hookTestRoot(t, `def begin(run):
    response = http.get(run.inputs["url"])
    return [start_step(id="work",pool="dev",prompt="Must never start after cancellation")]
def completed(run, step):
    return []
def handle(event, args):
    return []
`)
	// The timeout is wall time. 10s ran out under a loaded parallel run
	// before the cancel landed, failing the hook instead (JOB-117).
	appendConfig(t, root, "automation: {http: true, timeout: 1m}\n")
	c := controltest.StartWith(t, root)
	run := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic", Inputs: map[string]any{"url": server.URL}})
	select {
	case <-entered:
	case <-time.After(controltest.DialWait):
		t.Fatal("hook did not issue its HTTP request")
	}
	c.Pass(1)
	cancelRun(t, c.Admin, run.Run.ID)
	unblock()
	var audit []store.Record
	c.PassUntil(func() bool {
		audit = listAutomation(c, rpc.AutomationListParams{Run: run.Run.ID})
		return len(audit) == 1 && audit[0].State == "superseded"
	}, "cancelled hook applied actions or did not finish")
	assert.Empty(t, showRun(t, c.Admin, run.Run.ID).Steps)
	trace := showAutomation(c, audit[0].Key)
	require.Len(t, trace.Calls, 1)
	assert.Equal(t, "completed", trace.Calls[0].State)
	var call map[string]any
	require.NoError(t, json.Unmarshal(trace.Calls[0].Value, &call))
	assert.Equal(t, audit[0].Key, call["invocation"])
	observation, ok := call["observation"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "http.get", observation["capability"])
}

const routingHooks = `def begin(run):
    return [start_step(id="work", pool="dev", prompt="Work " + run.inputs["task"], inputs=run.inputs, retries=2, output_schema={"type":"object", "required":["route"], "properties":{"route":{"enum":["small","large"]}}, "additionalProperties":False})]

def completed(run, step):
    if step.id == "work":
        return [start_step(id=step.output["route"], pool="dev", prompt="Review selected route", needs=["work"])]
    return [finish_run(outcome="done", output={"selected":step.id, "data":run.inputs.get("data", {})})]

def handle(event, args):
    return [start_run(workflow="dynamic", key=event.payload["key"], inputs={"task":event.payload["task"]})]
`

// A graph change is visible before the worker marks its journal entry done.
func appliedHookRecords(c *controltest.Controller, run string) []store.Record {
	var records []store.Record
	c.PassUntil(func() bool {
		records = listAutomation(c, rpc.AutomationListParams{Run: run})
		return !slices.ContainsFunc(records, func(r store.Record) bool { return r.State == "planned" })
	}, "applied hook plan did not leave the planned state")
	return records
}

func TestHookWorkflowRoutesValidatedOutputAndSurvivesRestart(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, routingHooks)
	c := controltest.StartWith(t, root)
	started := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic", Key: "task-1", Inputs: map[string]any{"task": "nested input", "data": map[string]any{"count": int64(9007199254740993)}}})
	c.PassUntil(func() bool { return len(showRun(t, c.Admin, started.Run.ID).Steps) == 1 }, "start hook did not create work")
	run := showRun(t, c.Admin, started.Run.ID)
	assert.Equal(t, domain.StatusOpen, run.Run.Status)
	assert.Equal(t, "Work nested input", run.Steps[0].Body)
	work := run.Steps[0]
	require.Contains(t, string(work.Fields), "9007199254740993", "structured inputs must survive durable invocation and action planning")
	var invalid domain.Ticket
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: work.ID, Output: map[string]any{"route": "invalid"}}, &invalid)
	assert.Equal(t, domain.StatusOpen, invalid.Status)
	f := stepFields(t, invalid)
	assert.Equal(t, 1, f.Failures)
	assert.Nil(t, f.StructuredOutput)
	c.Pass(2)
	require.Len(t, showRun(t, c.Admin, started.Run.ID).Steps, 1)
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: work.ID, Outcome: "selected", Output: map[string]any{"route": "small"}}, nil)
	c.PassUntil(func() bool { return len(showRun(t, c.Admin, started.Run.ID).Steps) == 2 }, "completion hook did not route")
	run = showRun(t, c.Admin, started.Run.ID)
	require.Equal(t, domain.StatusOpen, run.Run.Status)
	var selected domain.Ticket
	for _, step := range run.Steps {
		sf := stepFields(t, step)
		assert.NotEqual(t, "large", sf.Step)
		if sf.Step == "small" {
			selected = step
		}
	}
	require.NotEmpty(t, selected.ID)
	c.Stop()
	c = controltest.StartWith(t, root)
	c.Pass(2)
	require.Len(t, showRun(t, c.Admin, started.Run.ID).Steps, 2)
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: selected.ID, Output: map[string]any{"summary": "reviewed"}}, nil)
	waitRunClosed(t, c, started.Run.ID, "explicit finish action did not close run")
	run = showRun(t, c.Admin, started.Run.ID)
	rf, err := domain.DecodeFields[domain.RunFields](run.Run)
	require.NoError(t, err)
	assert.Equal(t, "small", rf.Automation.Output["selected"])
	require.Contains(t, string(run.Run.Fields), "9007199254740993", "structured data must remain exact through restart and finish actions")
	assert.Len(t, rf.Automation.Applied, 3)
	audit := appliedHookRecords(c, run.Run.ID)
	require.Len(t, audit, 3)
	for _, record := range audit {
		assert.Equal(t, "done", record.State)
		require.NotEmpty(t, showAutomation(c, record.Key).Attempts)
	}
}

func TestHookInvalidLaterActionDoesNotCreateEarlierStep(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return [start_step(id="valid",pool="dev",prompt="Do work"), start_step(id="invalid",pool="missing",prompt="Must reject whole batch")]
def completed(run, step):
    return []
def handle(event, args):
    return []
`)
	c := controltest.StartWith(t, root)
	run := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic"})
	waitRunState(t, c, run.Run.ID, domain.RunNeedsHuman, "invalid batch did not fail")
	assert.Empty(t, showRun(t, c.Admin, run.Run.ID).Steps)
	audit := listAutomation(c, rpc.AutomationListParams{Run: run.Run.ID})
	require.Len(t, audit, 1)
	assert.Equal(t, "failed", audit[0].State)
	var value map[string]any
	require.NoError(t, json.Unmarshal(audit[0].Value, &value))
	assert.Contains(t, value["error"], "missing")
}

func TestHookResumeReusesCompletedCallAfterPromptRepair(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	root := hookTestRoot(t, `def begin(run):
    response = http.get(run.inputs["url"])
    return [start_step(id="work",pool="dev",prompt_file="retry.md",inputs={"ok":response.json()["ok"]})]
def completed(run, step):
    return [finish_run(outcome="done")]
def handle(event, args):
    return []
`)
	appendConfig(t, root, "automation: {http: true}\n")
	c := controltest.StartWith(t, root)
	run := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic", Inputs: map[string]any{"url": server.URL}})
	waitRunState(t, c, run.Run.ID, domain.RunNeedsHuman, "missing prompt did not stop hook")
	c.Stop()
	c = controltest.StartWith(t, root)
	testutil.WriteText(t, filepath.Join(root.Dir, "retry.md"), "HTTP returned {{.ok}}")
	c.Call(rpc.MethodRunResume, rpc.RunResumeParams{ID: run.Run.ID}, nil)
	c.PassUntil(func() bool { return len(showRun(t, c.Admin, run.Run.ID).Steps) == 1 }, "resumed hook did not create step")
	records := appliedHookRecords(c, run.Run.ID)
	assert.EqualValues(t, 1, requests.Load())
	require.Len(t, records, 1)
	assert.Equal(t, "done", records[0].State)
	audit := showAutomation(c, records[0].Key)
	assert.Len(t, audit.Attempts, 2)
	assert.Len(t, audit.Calls, 1)
	var attempt struct {
		ReusedCalls []struct {
			SourceAttempt int64 `json:"source_attempt"`
			Index         int   `json:"index"`
		} `json:"reused_calls"`
	}
	require.NoError(t, json.Unmarshal(audit.Attempts[1].Value, &attempt))
	require.Len(t, attempt.ReusedCalls, 1)
	assert.EqualValues(t, 1, attempt.ReusedCalls[0].SourceAttempt)
	assert.Equal(t, 1, attempt.ReusedCalls[0].Index)
}

func TestHookInterruptedExternalCallRemainsUnknownAcrossRestart(t *testing.T) {
	t.Parallel()
	entered := make(chan struct{})
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			close(entered)
		}
		<-r.Context().Done()
	}))
	defer server.Close()
	root := hookTestRoot(t, `def begin(run):
    http.get(run.inputs["url"])
    return [start_step(id="work",pool="dev",prompt="Must not repeat unknown effect")]
def completed(run, step):
    return []
def handle(event, args):
    return []
`)
	appendConfig(t, root, "automation: {http: true, timeout: 1m}\n")
	c := controltest.StartWith(t, root)
	run := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic", Inputs: map[string]any{"url": server.URL}})
	select {
	case <-entered:
	case <-time.After(controltest.DialWait):
		t.Fatal("hook did not begin external effect")
	}
	c.Stop()
	c = controltest.StartWith(t, root)
	waitRunState(t, c, run.Run.ID, domain.RunNeedsHuman, "unknown effect was not surfaced after restart")
	assert.Empty(t, showRun(t, c.Admin, run.Run.ID).Steps)
	assert.EqualValues(t, 1, requests.Load())
	records := listAutomation(c, rpc.AutomationListParams{Run: run.Run.ID})
	require.Len(t, records, 1)
	audit := showAutomation(c, records[0].Key)
	require.Len(t, audit.Calls, 1)
	assert.Equal(t, "UNKNOWN", audit.Calls[0].State)
	err := c.Admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: run.Run.ID}, nil)
	require.ErrorContains(t, err, "reconcile")
	assert.EqualValues(t, 1, requests.Load())
}

func TestHookAdmittedGenericDeliveryDeduplicatesAcrossRestart(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, routingHooks)
	c := controltest.StartWith(t, root)
	put := openGenericSpool(t, root)
	const payload = `{"event":"tasks","key":"widget-1","task":"Add a verbose flag"}`
	put(c, "delivery-1", payload)
	var runs []domain.Ticket
	c.PassUntil(func() bool {
		runs = listRuns(t, c.Admin, rpc.RunListParams{})
		return len(runs) == 1 && len(showRun(t, c.Admin, runs[0].ID).Steps) == 1
	}, "admitted generic event did not start workflow")
	c.Stop()
	c = controltest.StartWith(t, root)
	put(c, "delivery-1", payload)
	c.Pass(3)
	runs = listRuns(t, c.Admin, rpc.RunListParams{})
	require.Len(t, runs, 1)
	invocations := listAutomation(c, rpc.AutomationListParams{Trigger: "custom"})
	require.Len(t, invocations, 1)
	assert.Equal(t, "done", invocations[0].State)
	var provenance map[string]map[string]any
	require.NoError(t, json.Unmarshal(runs[0].Meta, &provenance))
	assert.Equal(t, invocations[0].Key, provenance["automation"]["invocation"])
}

func TestHookDocumentedCUEWorkflowFixture(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, "")
	require.NoError(t, os.Remove(root.Config()))
	require.NoError(t, os.CopyFS(root.Dir, os.DirFS("../../config/testdata/cue-starlark-example")))
	_, err := config.Load(root)
	require.NoError(t, err)
	c := controltest.StartWith(t, root)
	run := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "demo-hooked", Vars: map[string]string{"task": "Add a verbose flag", "pool": "demo-dev"}})
	c.PassUntil(func() bool { return len(showRun(t, c.Admin, run.Run.ID).Steps) == 1 }, "documented fixture did not create implementation step")
	step := showRun(t, c.Admin, run.Run.ID).Steps[0]
	assert.Contains(t, step.Body, "Add a verbose flag")
	assert.NotContains(t, step.Body, "{{")
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: step.ID, Outcome: "implemented", Output: map[string]any{"summary": "Verbose flag added"}}, nil)
	waitRunClosed(t, c, run.Run.ID, "documented completion callback did not finish run")
	fields, err := domain.DecodeFields[domain.RunFields](showRun(t, c.Admin, run.Run.ID).Run)
	require.NoError(t, err)
	assert.Equal(t, "Verbose flag added", fields.Automation.Output["summary"])
}

func TestHookTimerEmptyActionsRetainScheduleAcrossRestart(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return []
def completed(run, step):
    return []
def handle(event, args):
    return []
`)
	patchFile(t, filepath.Join(root.Dir, "pack.cue"), `    on: [{"source": "generic", "event": "tasks"}]`, `    when: {cron: "*/5 * * * *"}`)
	c := controltest.StartWith(t, root)
	c.Clock.Advance(5 * time.Minute)
	read := func() []store.Record { return listAutomation(c, rpc.AutomationListParams{Trigger: "custom"}) }
	c.PassUntil(func() bool { r := read(); return len(r) == 1 && r[0].State == "done" }, "timer did not invoke empty hook")
	c.Clock.Advance(time.Minute)
	c.Pass(2)
	require.Len(t, read(), 1)
	clock := c.Clock
	c.Stop()
	c = controltest.Start(t, root, control.Options{Clock: clock})
	c.Pass(2)
	require.Len(t, read(), 1)
	clock.Advance(4 * time.Minute)
	c.PassUntil(func() bool { r := read(); return len(r) == 2 && r[0].State == "done" }, "restart lost timer cadence")
}

func TestHookBatchOrderBlocksDynamicSourceSteps(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return [start_step(id="work",pool="dev",prompt="Issue " + run.inputs["issue"])]
def completed(run, step):
    return [finish_run(outcome="done")]
def handle(event, args):
    return []
`)
	patchFile(t, filepath.Join(root.Dir, "pack.cue"), "  dynamic: {\n", "  dynamic: {\n    vars: [\"issue\"]\n")
	c := controltest.StartWith(t, root)
	var batch rpc.BatchResult
	c.Call(rpc.MethodBatchStart, rpc.BatchStartParams{Workflow: "dynamic", Key: "ordered", Issues: []string{"1", "2"}, Order: []string{"1>2"}}, &batch)
	require.Len(t, batch.Runs, 2)
	c.PassUntil(func() bool {
		return len(showRun(t, c.Admin, batch.Runs[0].Run.ID).Steps) == 1 && len(showRun(t, c.Admin, batch.Runs[1].Run.ID).Steps) == 1
	}, "batch hooks did not create source steps")
	first := showRun(t, c.Admin, batch.Runs[0].Run.ID).Steps[0]
	second := showRun(t, c.Admin, batch.Runs[1].Run.ID).Steps[0]
	var ready []domain.Ticket
	c.Call(rpc.MethodReady, rpc.ReadyParams{Pool: "dev"}, &ready)
	require.Len(t, ready, 1)
	assert.Equal(t, first.ID, ready[0].ID)
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: first.ID}, nil)
	c.PassUntil(func() bool {
		c.Call(rpc.MethodReady, rpc.ReadyParams{Pool: "dev"}, &ready)
		return len(ready) == 1 && ready[0].ID == second.ID
	}, "explicit completion did not release next run")
	err := c.Admin.Call(t.Context(), rpc.MethodBatchStart, rpc.BatchStartParams{Workflow: "dynamic", Key: "cycle", Issues: []string{"3", "4"}, Order: []string{"3>4", "4>3"}}, nil)
	require.Error(t, err)
}

func TestHookReviewLoopReusesStepsAndClearsPriorOutput(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return [start_step(id="work",pool="dev",prompt="Implement")]
def completed(run, step):
    if step.id == "work":
        for existing in run.steps:
            if existing.id == "review":
                return []
        return [start_step(id="review",pool="dev",prompt="Review",needs=["work"])]
    return [finish_run(outcome="done")]
def handle(event, args):
    return []
`)
	c := controltest.StartWith(t, root)
	run := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic"})
	c.PassUntil(func() bool { return len(showRun(t, c.Admin, run.Run.ID).Steps) == 1 }, "work step missing")
	work := showRun(t, c.Admin, run.Run.ID).Steps[0]
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: work.ID, Output: map[string]any{"summary": "first attempt"}}, nil)
	c.PassUntil(func() bool { return len(showRun(t, c.Admin, run.Run.ID).Steps) == 2 }, "review step missing")
	review := showRun(t, c.Admin, run.Run.ID).Steps[1]
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: review.ID, Resolution: domain.ResolutionRequestChanges, Comment: "Add the missing validation"}, nil)
	current := showRun(t, c.Admin, run.Run.ID)
	assert.Equal(t, domain.StatusOpen, current.Steps[0].Status)
	assert.Equal(t, domain.StatusOpen, current.Steps[1].Status)
	fields := stepFields(t, current.Steps[0])
	assert.Nil(t, fields.StructuredOutput)
	require.NotNil(t, fields.Changes)
	assert.Contains(t, fields.Changes.Findings, "missing validation")
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: work.ID, Output: map[string]any{"summary": "validation added"}}, nil)
	c.PassUntil(func() bool {
		return len(listAutomation(c, rpc.AutomationListParams{Run: run.Run.ID, State: "done"})) == 3
	}, "revised work callback did not complete")
	assert.Len(t, showRun(t, c.Admin, run.Run.ID).Steps, 2)
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: review.ID}, nil)
	waitRunClosed(t, c, run.Run.ID, "review did not finish run")
}

// A callback run pins its code, grants and the references accepted at start,
// not the rest of the configuration, which a live pack checkout reloads often.
func TestHookRunPinSurvivesUnrelatedReloadOnly(t *testing.T) {
	t.Parallel()
	const script = `def begin(run):
    return [start_step(id="a",pool="dev",prompt="first")]
def completed(run, step):
    if step.id == "a":
        return [start_step(id="b",pool=run.inputs["next"],prompt="second",needs=["a"])]
    return [finish_run(outcome="done")]
def handle(event, args):
    return []
`
	pool := func(name string) string {
		return "  " + name + `: {project: "js", agent: "fake", max_sessions: 0, dir: "$ROOT"}` + "\n"
	}
	for name, tc := range map[string]struct {
		next   string
		before string // pools present when the run starts
		edit   func(t *testing.T, root config.Root, pack string) string
		done   bool
		// pinChanged: resume is refused. Otherwise it retries and the
		// pinned reference scope rejects the action again.
		pinChanged bool
	}{
		"unrelated pool and workflow": {next: "dev", done: true, edit: func(_ *testing.T, _ config.Root, pack string) string {
			pack = strings.Replace(pack, "pools: {\n", "pools: {\n"+pool("other"), 1)
			return strings.Replace(pack, "workflows: {\n", "workflows: {\n  \"other-flow\": {steps: [{id: \"x\", pool: \"other\", title: \"x\", prompt: \"x\"}]}\n", 1)
		}},
		"pool added after start": {next: "later", edit: func(_ *testing.T, _ config.Root, pack string) string {
			return strings.Replace(pack, "pools: {\n", "pools: {\n"+pool("later"), 1)
		}},
		"pool removed after start": {next: "spare", before: pool("spare"), edit: func(_ *testing.T, root config.Root, pack string) string {
			return strings.Replace(pack, strings.ReplaceAll(pool("spare"), "$ROOT", root.Dir), "", 1)
		}},
		"callback source": {next: "dev", pinChanged: true, edit: func(t *testing.T, root config.Root, pack string) string {
			path := filepath.Join(root.Dir, "hooks.star")
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			testutil.WriteFile(t, path, append(data, []byte("# changed\n")...), 0o600)
			return pack
		}},
		"capability grant": {next: "dev", pinChanged: true, edit: func(t *testing.T, root config.Root, pack string) string {
			appendConfig(t, root, "automation: {http: true}\n")
			return pack
		}},
	} {
		t.Run(name, func(t *testing.T) {
			root := hookTestRoot(t, script)
			pinCallbacks(t, root)
			path := filepath.Join(root.Dir, "pack.cue")
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			pack := strings.Replace(string(data), "pools: {\n", "pools: {\n"+strings.ReplaceAll(tc.before, "$ROOT", root.Dir), 1)
			testutil.WriteText(t, path, pack)
			c := controltest.StartWith(t, root)
			run := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic", Inputs: map[string]any{"next": tc.next}})
			c.PassUntil(func() bool { return len(showRun(t, c.Admin, run.Run.ID).Steps) == 1 }, "first step not created")
			first := showRun(t, c.Admin, run.Run.ID).Steps[0]
			pack = strings.ReplaceAll(tc.edit(t, root, pack), "$ROOT", root.Dir)
			testutil.WriteText(t, path, pack)
			c.Call(rpc.MethodReload, struct{}{}, nil)
			c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: first.ID}, nil)
			if tc.done {
				c.PassUntil(func() bool { return len(showRun(t, c.Admin, run.Run.ID).Steps) == 2 }, "second step not created after reload")
				c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: showRun(t, c.Admin, run.Run.ID).Steps[1].ID}, nil)
				waitRunClosed(t, c, run.Run.ID, "run did not finish after unrelated reload")
				return
			}
			waitRunState(t, c, run.Run.ID, domain.RunNeedsHuman, "changed authority did not stop the run")
			assert.Len(t, showRun(t, c.Admin, run.Run.ID).Steps, 1)
			err = c.Admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: run.Run.ID}, nil)
			if tc.pinChanged {
				assert.Error(t, err, "resume must not adopt the changed pin")
				return
			}
			require.NoError(t, err)
			waitRunState(t, c, run.Run.ID, domain.RunNeedsHuman, "retried action outside the accepted scope did not fail again")
			assert.Len(t, showRun(t, c.Admin, run.Run.ID).Steps, 1)
		})
	}
}

// TestHookGitHubUsesIdentity: the github built-in authenticates with the
// identity covering the repo, read per call, and journals the call.
func TestHookGitHubUsesIdentity(t *testing.T) {
	t.Parallel()
	var auth atomic.Value
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"workflow_runs":[{"head_sha":"abc123","conclusion":"failure"}]}`))
	}))
	defer server.Close()
	root := hookTestRoot(t, `def begin(run):
    return []
def completed(run, step):
    return []
def handle(event, args):
    runs = github.get("/repos/acme/widget/actions/runs", params={"branch": "master", "per_page": 1}).json()["workflow_runs"]
    return [start_run(workflow="dynamic", key="red-" + runs[0]["head_sha"])]
`)
	testutil.WriteText(t, filepath.Join(root.Dir, "gh-token"), "ghp_first\n")
	extra := "automation: {github: true}\nidentities:\n  bot: {kind: github-token, token_file: " + filepath.Join(root.Dir, "gh-token") + ", api_url: " + server.URL + ", repos: [acme/widget]}\n"
	appendConfig(t, root, extra)
	c := controltest.StartWith(t, root)
	put := openGenericSpool(t, root)
	put(c, "d1", `{"event":"tasks"}`)
	var runs []domain.Ticket
	c.PassUntil(func() bool {
		runs = listRuns(t, c.Admin, rpc.RunListParams{})
		return len(runs) == 1
	}, "handler did not start a run from the GitHub response")
	rf, err := domain.DecodeFields[domain.RunFields](runs[0])
	require.NoError(t, err)
	assert.Equal(t, "red-abc123", rf.Key)
	assert.Equal(t, "Bearer ghp_first", auth.Load())
	// A rotated token file is picked up by the next call.
	testutil.WriteText(t, filepath.Join(root.Dir, "gh-token"), "ghp_second\n")
	put(c, "d2", `{"event":"tasks"}`)
	c.PassUntil(func() bool { return auth.Load() == "Bearer ghp_second" }, "token was not read per call")
	invocations := listAutomation(c, rpc.AutomationListParams{Trigger: "custom"})
	require.NotEmpty(t, invocations)
	trace := showAutomation(c, invocations[len(invocations)-1].Key)
	require.Len(t, trace.Calls, 1)
	assert.Contains(t, string(trace.Calls[0].Value), `"capability":"github.get"`)
	assert.NotContains(t, string(trace.Calls[0].Value), "ghp_")
}

// TestHookReadsAndTicketActions: a handler reads the store, files a ticket
// once per key and comments on an existing one, and time.now() is the
// invocation's accepted time.
func TestHookReadsAndTicketActions(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return []
def completed(run, step):
    return []
def handle(event, args):
    open = tickets(kind="task", status="open", label="watch")
    actions = [create_ticket(title="Plan next step", key="replan", pool="dev", labels=["plan"], priority=1, body="filed at " + str(time.now().unix))]
    for t in open:
        actions.append(comment(ticket=t["id"], body="seen by " + event.event))
    return result(actions=actions, output={"open": len(open), "runs": len(runs(workflow="dynamic"))})
`)
	c := controltest.StartWith(t, root)
	watched := createTicket(t, c.Admin, rpc.CreateParams{Project: "js", Title: "watched", Labels: []string{"watch"}})
	put := openGenericSpool(t, root)
	var records []store.Record
	done := func(n int) func() bool {
		return func() bool {
			records = listAutomation(c, rpc.AutomationListParams{Trigger: "custom"})
			finished := 0
			for _, r := range records {
				if r.State == "done" {
					finished++
				}
			}
			return finished == n
		}
	}
	put(c, "d1", `{"event":"tasks"}`)
	c.PassUntil(done(1), "handler did not finish")
	put(c, "d2", `{"event":"tasks"}`)
	c.PassUntil(done(2), "second handler did not finish")
	planned := listTickets(t, c.Admin, rpc.ListParams{Label: "plan"})
	require.Len(t, planned, 1, "create_ticket must dedup on its key while the ticket is open")
	assert.Equal(t, "dev", planned[0].Pool)
	assert.Equal(t, 1, planned[0].Priority)
	assert.Contains(t, planned[0].Body, "filed at ")
	assert.Contains(t, string(planned[0].Meta), `"trigger":{"key":"custom/replan","name":"custom"}`)
	thread := getTicket(t, c.Admin, watched.ID)
	require.Len(t, thread.Comments, 2)
	assert.Equal(t, "seen by tasks", thread.Comments[0].Body)
	trace := showAutomation(c, records[0].Key)
	capabilities := []string{}
	for _, call := range trace.Calls {
		var v struct {
			Observation struct {
				Capability string `json:"capability"`
			} `json:"observation"`
		}
		require.NoError(t, json.Unmarshal(call.Value, &v))
		capabilities = append(capabilities, v.Observation.Capability)
	}
	assert.Equal(t, []string{"tickets", "runs"}, capabilities, "store reads are journaled")
}

// TestHookScanHandler: a when.scan trigger with a handler gets each
// finding as an event; its run carries the finding id, so the finding is held
// while the run is open and max_runs counts it.
func TestHookScanHandler(t *testing.T) {
	t.Parallel()
	root := loadHookRoot(t, newConfig().pack("pack.cue").noopAgent().root(t), `packs: test: {
path: "."
prefix: ""
vars: {}
pools: {
  plan: {
    project: "js"
    agent: "fake"
    max_sessions: 0
    dir: "$ROOT"
  }
}
workflows: {
  triage: {
    project: "js"
    vars: ["signal", "subject"]
    steps: [{"id": "diagnose", "pool": "plan", "title": "Finding {{.signal}} {{.subject}}", "prompt": "x"}]
  }
}
triggers: {
  scan: {
    when: {
      scan: [{"signal": "blocked", "after": "1h"}]
    }
    handler: "hooks.star:finding"
    args: {
      workflow: "triage"
    }
    max_runs: 1
  }
}
}
`, `def finding(event, args):
    if event.source != "scan" or event.trigger != "scan":
        fail("not a finding event")
    p = event.payload
    return [start_run(workflow=args["workflow"], key="sc-" + p["subject"], inputs={"signal": p["signal"], "subject": p["subject"]})]
`)
	c := controltest.StartWith(t, root)
	blocked := createTicket(t, c.Admin, rpc.CreateParams{Project: "js", Title: "stuck", Labels: []string{"blocked"}})
	c.Clock.Advance(2 * time.Hour)
	var runs []domain.Ticket
	c.PassUntil(func() bool {
		runs = listRuns(t, c.Admin, rpc.RunListParams{})
		return len(runs) == 1
	}, "scan handler did not start a run")
	rf, err := domain.DecodeFields[domain.RunFields](runs[0])
	require.NoError(t, err)
	assert.Equal(t, "sc-"+blocked.ID, rf.Key)
	assert.Equal(t, "blocked", rf.Vars["signal"])
	assert.Contains(t, string(runs[0].Meta), `"finding":"blocked:`+blocked.ID+`"`)
	// Held while the run is open, then max_runs 1 holds it for good.
	c.Clock.Advance(time.Hour)
	c.Pass(3)
	runs = listRuns(t, c.Admin, rpc.RunListParams{})
	require.Len(t, runs, 1)
	cancelRun(t, c.Admin, runs[0].ID)
	c.Clock.Advance(time.Hour)
	c.Pass(3)
	runs = listRuns(t, c.Admin, rpc.RunListParams{})
	require.Len(t, runs, 1, "max_runs must count handler runs")
	assert.Equal(t, domain.StatusClosed, runs[0].Status)
}

func TestSyncHandlers(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return []
def completed(run, step):
    return []
def handle(event, args):
    return []
def push(event, args):
    if not event.get("target"):
        return {"decision": "deny", "reason": "push needs a target"}
    if event["target"] in args["protected"]:
        return {"decision": "deny", "reason": "no push to " + event["target"]}
    _ = len(tickets(kind="task", status="open"))
    return {}
`)
	appendConfig(t, root, `hooks:
  - {on: action, actions: [push], handler: hooks.star:push, args: {protected: [master, main]}, timeout: 5s}
`)
	_, err := config.Load(root)
	require.NoError(t, err)
	c := controltest.StartWith(t, root)

	guard := func(target string) rpc.GuardResult {
		var r rpc.GuardResult
		c.Call(rpc.MethodGuard, rpc.GuardParams{Action: "push", Target: target}, &r)
		return r
	}
	assert.Equal(t, rpc.GuardResult{Decision: domain.GuardDeny, Reason: "push needs a target"}, guard(""))
	assert.Equal(t, rpc.GuardResult{Decision: domain.GuardDeny, Reason: "no push to master"}, guard("master"))
	assert.Equal(t, domain.GuardAllow, guard("feature").Decision)
	var other rpc.GuardResult
	c.Call(rpc.MethodGuard, rpc.GuardParams{Action: "comment"}, &other)
	assert.Equal(t, domain.GuardAllow, other.Decision, "actions limits the hook")

	records := listAutomation(c, rpc.AutomationListParams{State: hooks.SyncDone})
	require.Len(t, records, 3)
	var trace rpc.AutomationResult
	for _, r := range records {
		if tr := showAutomation(c, r.Key); len(tr.Calls) > 0 {
			trace = tr
		}
	}
	require.Len(t, trace.Calls, 1, "the store read is journaled")

	// Sync journals are pruned after three days; a pass runs the prune.
	c.Clock.Advance(73 * time.Hour)
	c.Pass(1)
	assert.Empty(t, listAutomation(c, rpc.AutomationListParams{State: hooks.SyncDone}))
	err = c.Admin.Call(t.Context(), rpc.MethodAutomationShow, rpc.IDParams{ID: trace.Invocation.Key}, nil)
	require.ErrorIs(t, err, domain.ErrNotFound)
}

// A script scan signal returns subject -> detail; an issue with an open
// run in its repo is skipped, and the answer stands until the next poll.
func TestScanScriptSignal(t *testing.T) {
	t.Parallel()
	root := newConfig().pack("pack.cue").noopAgent().root(t)
	// The scan trigger is loaded by a reload after issue 8's run exists: the
	// controller's first pass runs at start, and a scan that saw 8 without
	// its run would start a run for it.
	packBase := `pools: {
  plan: {
    project: "js"
    agent: "fake"
    max_sessions: 0
    dir: "$ROOT"
  }
}
workflows: {
  triage: {
    project: "js"
    vars: ["signal", "subject", "detail"]
    steps: [{"id": "diagnose", "pool": "plan", "title": "Finding {{.signal}} {{.subject}}", "prompt": "x"}]
  }
  issue: {
    project: "js"
    repo: "acme/widget"
    issue: "issue"
    vars: ["issue"]
    steps: [{"id": "work", "pool": "plan", "title": "Work {{.issue}}", "prompt": "x"}]
  }
}
`
	scan := `triggers: {
  scan: {
    when: {
      scan: [{"signal": "issue_no_run", "repo": "acme/widget", "script": "signals.star:issues", "args": {"label": "watch"}, "poll": "10m"}]
    }
    run: {
      workflow: "triage"
      vars: {
        signal: "{{.signal}}"
        subject: "{{.subject}}"
        detail: "{{.detail}}"
      }
    }
    max_runs: 1
  }
}
`
	writePack := func(pack string) {
		testutil.WriteText(t, filepath.Join(root.Dir, "pack.cue"), strings.ReplaceAll(pack, "$ROOT", root.Dir))
	}
	writePack(packBase)
	testutil.WriteText(t, filepath.Join(root.Dir, "signals.star"), `def issues(args):
    found = {"#7": "open, no run", "8": "open, no run"}
    for t in tickets(label=args["label"], status="open"):
        found[t["title"]] = "from the store"
    return found
`)
	_, err := config.Load(root)
	require.NoError(t, err)
	c := controltest.StartWith(t, root)
	c.Call(rpc.MethodRunStart, rpc.RunStartParams{Workflow: "issue", Vars: map[string]string{"issue": "8"}}, nil)
	writePack(packBase + scan)
	c.Call(rpc.MethodReload, struct{}{}, nil)
	var runs []domain.Ticket
	scanRuns := func() []domain.Ticket {
		runs = slices.DeleteFunc(listRuns(t, c.Admin, rpc.RunListParams{}), func(r domain.Ticket) bool {
			rf, err := domain.DecodeFields[domain.RunFields](r)
			return err != nil || rf.Workflow != "triage"
		})
		return runs
	}
	c.PassUntil(func() bool { return len(scanRuns()) == 1 }, "script signal did not start a run")
	rf, err := domain.DecodeFields[domain.RunFields](runs[0])
	require.NoError(t, err)
	assert.Equal(t, "7", rf.Vars["subject"], "issue 8 has an open run")
	assert.Equal(t, "open, no run", rf.Vars["detail"])

	// A new subject waits for the next poll.
	c.Call(rpc.MethodTicketCreate, rpc.CreateParams{Project: "js", Title: "9", Labels: []string{"watch"}}, nil)
	c.Pass(3)
	require.Len(t, scanRuns(), 1)
	c.Clock.Advance(11 * time.Minute)
	c.PassUntil(func() bool { return len(scanRuns()) == 2 }, "next poll did not see the new subject")
}

// TestHookReadsComments: runs(key=, comments=True) and
// tickets(parent=, comments=True) return the comments workers wrote,
// oldest first, and the same calls without the flag have no key.
func TestHookReadsComments(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, `def begin(run):
    return [start_step(id="work", pool="dev", prompt="Work")]
def completed(run, step):
    return []
def handle(event, args):
    r = runs(key="task-1", comments=True)
    kids = tickets(parent=r[0]["id"], comments=True)
    seen = {
        "run": r[0]["comments"],
        "steps": [[k["id"], k["comments"]] for k in kids],
        "plain": ["comments" in x for x in runs(key="task-1") + tickets(parent=r[0]["id"])],
    }
    return [comment(ticket=event.payload["sink"], body=json.encode(seen))]
`)
	c := controltest.StartWith(t, root)
	started := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic", Key: "task-1"})
	c.PassUntil(func() bool { return len(showRun(t, c.Admin, started.Run.ID).Steps) == 1 }, "start hook did not create work")
	step := showRun(t, c.Admin, started.Run.ID).Steps[0]
	c.Call(rpc.MethodCommentAdd, rpc.CommentParams{ID: step.ID, Body: "first"}, nil)
	c.Call(rpc.MethodCommentAdd, rpc.CommentParams{ID: step.ID, Body: "PR https://example.test/pr/1"}, nil)
	sink := createTicket(t, c.Admin, rpc.CreateParams{Project: "js", Title: "sink"})

	put := openGenericSpool(t, root)
	put(c, "d1", `{"event":"tasks","sink":"`+sink.ID+`"}`)
	var thread rpc.ShowResult
	c.PassUntil(func() bool {
		thread = getTicket(t, c.Admin, sink.ID)
		return len(thread.Comments) == 1
	}, "handler did not comment")

	// "steps" is a list of [id, comments] pairs.
	var seen struct {
		Run   []map[string]any    `json:"run"`
		Steps [][]json.RawMessage `json:"steps"`
		Plain []bool              `json:"plain"`
	}
	require.NoError(t, json.Unmarshal([]byte(thread.Comments[0].Body), &seen))
	assert.Empty(t, seen.Run, "a run without comments has an empty list")
	assert.Equal(t, []bool{false, false}, seen.Plain, "no comments key without the flag")
	require.Len(t, seen.Steps, 1)
	var id string
	require.NoError(t, json.Unmarshal(seen.Steps[0][0], &id))
	assert.Equal(t, step.ID, id)
	var cs []map[string]any
	require.NoError(t, json.Unmarshal(seen.Steps[0][1], &cs))
	require.Len(t, cs, 2)
	for i, body := range []string{"first", "PR https://example.test/pr/1"} {
		assert.Equal(t, body, cs[i]["body"])
		assert.ElementsMatch(t, []string{"id", "author", "body", "created_at"}, slices.Collect(maps.Keys(cs[i])))
	}
}

// wakeRoot is hookTestRoot with a dev pool that may start one fake-agent
// session, so an agent step a callback creates gets a session.
func wakeRoot(t *testing.T, script string) config.Root {
	t.Helper()
	root := newConfig().pack("pack.cue").fakeAgent().root(t)
	pack := `packs: test: {
path: "."
prefix: ""
vars: {}
pools: {
  dev: {
    project: "js"
    agent: "fake"
    max_sessions: 1
    dir: "$ROOT"
  }
}
` + dynamicWorkflow + `}
`
	return loadHookRoot(t, root, pack, script)
}

// TestCallbackStepsStartWithoutTicker (JOB-193): the ticker never fires
// and no test pass runs after the controller's first. A callback creates
// a command step, which runs and closes; the next callback creates an
// agent step in a pool with no session, which gets one and claims the
// step. Each step used to wait for the next 30s tick.
func TestCallbackStepsStartWithoutTicker(t *testing.T) {
	t.Parallel()
	root := wakeRoot(t, `def begin(run):
    return [start_step(id="gate", type="command", pool="dev", run="printf 'outcome: ready\\n'")]

def completed(run, step):
    if step.id == "gate":
        return [start_step(id="review", pool="dev", prompt="Review it", needs=["gate"])]
    return [finish_run(outcome="done")]
`)
	// The fake clock never advances, so no ticker or poll timer fires.
	c := controltest.StartWith(t, root)
	started := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic"})

	require.Eventually(t, func() bool {
		return showRun(t, c.Admin, started.Run.ID).Run.Status == domain.StatusClosed
	}, controltest.DialWait, 10*time.Millisecond, "callback steps did not run without a ticker")

	run := showRun(t, c.Admin, started.Run.ID)
	assert.Equal(t, "done", run.Run.Resolution)
	require.Len(t, run.Steps, 2)
	for _, step := range run.Steps {
		assert.Equal(t, domain.StatusClosed, step.Status)
		assert.Equal(t, "done", step.Resolution)
	}

	// Loop check: with nothing due, passes apply no invocation, so no
	// pass asks for another.
	audit := func() int {
		var records []store.Record
		c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{Run: started.Run.ID}, &records)
		return len(records)
	}
	assert.Equal(t, 3, audit(), "begin, gate completed, review completed")
	c.Pass(5)
	assert.Equal(t, 3, audit(), "passes with nothing due apply no invocation")
}

// TestIdleRunAppliesNoInvocationPerPass (JOB-193): a run waiting on an
// open step has nothing due, so passes (which kick the callback worker)
// apply no new invocation and so wake no further pass.
func TestIdleRunAppliesNoInvocationPerPass(t *testing.T) {
	t.Parallel()
	root := hookTestRoot(t, routingHooks)
	c := controltest.StartWith(t, root)
	started := startRun(t, c.Admin, rpc.RunStartParams{Workflow: "dynamic", Key: "idle", Inputs: map[string]any{"task": "x"}})
	records := func() []store.Record {
		var out []store.Record
		c.Call(rpc.MethodAutomationList, rpc.AutomationListParams{Run: started.Run.ID}, &out)
		return out
	}
	// The step can exist while its invocation is still planned, so wait
	// for the invocation to finish before taking the snapshot.
	c.PassUntil(func() bool {
		recs := records()
		return len(showRun(t, c.Admin, started.Run.ID).Steps) == 1 &&
			len(recs) == 1 && recs[0].State == "done"
	}, "start hook did not create work")
	before := records()
	require.Len(t, before, 1)
	c.Pass(10)
	assert.Equal(t, before, records(), "no invocation is created or changed by passes")
}
