package tracker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

const eventTriggerYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
triggers:
  green:
    on:
      - github: {event: workflow_run, action: completed, workflow: ci, branch: master, conclusion: success}
    command:
      run: echo deploy {{.event.head_sha}} >> deployed
  red:
    on:
      - github: {event: workflow_run, action: completed, workflow: ci, conclusion: failure}
    fallback: 10m
    when:
      check: red-check
    ticket: {title: "master red", pool: dev}
  broken:
    on:
      - github: {event: push, branch: broken}
    command:
      run: echo nope; exit 3
`

func newEventTriggerHarness(t *testing.T, yamlTmpl string) *trackerHarness {
	t.Helper()
	dir := t.TempDir()
	cfg, err := config.Parse(fmt.Appendf(nil, yamlTmpl, dir))
	require.NoError(t, err)
	return newTrackerHarness(t, cfg)
}

func workflowRunItem(delivery, branch, conclusion, sha string) domain.InboxItem {
	p, _ := json.Marshal(map[string]any{
		"action": "completed",
		"workflow_run": map[string]any{
			"name": "CI", "path": ".github/workflows/ci.yml", "head_branch": branch,
			"head_sha": sha, "conclusion": conclusion,
		},
		"repository": map[string]any{"full_name": "acme/app"},
	})
	return domain.InboxItem{Source: "github", DeliveryID: delivery, Kind: "workflow_run", RepoOrTeam: "acme/app", Payload: p}
}

func fireTriggerEvents(ctx context.Context, h *trackerHarness, items ...domain.InboxItem) {
	for _, it := range items {
		ev := triggers.EventOf(it)
		for name, tr := range h.cfg.Triggers {
			if len(tr.On) > 0 && triggers.On(tr, ev) {
				h.svc.Triggers.OnEvent(ctx, h.cfg, name, tr, ev)
			}
		}
	}
}

func triggerTickets(t *testing.T, st store.Store, name string) []domain.Ticket {
	t.Helper()
	ts, err := st.List(t.Context(), store.Filter{MetaPack: triggers.Pack, MetaKey: "name", MetaValue: name})
	require.NoError(t, err)
	return ts
}

// TestEventTrigger (JOB-62): a matching event fires once per commit,
// a repeat does nothing, a non-matching one does nothing, and the
// command sees the event fields.
func TestEventTrigger(t *testing.T) {
	t.Parallel()
	h := newEventTriggerHarness(t, eventTriggerYAML)
	ctx := t.Context()

	fireTriggerEvents(ctx, h, workflowRunItem("d1", "feature", "success", "aaa"))
	assert.Empty(t, triggerTickets(t, h.st, "green"), "other branch")

	fireTriggerEvents(ctx, h, workflowRunItem("d2", "master", "success", "bbb"), workflowRunItem("d3", "master", "success", "bbb"))
	ts := triggerTickets(t, h.st, "green")
	require.Len(t, ts, 1, "a redelivery of the same commit fires once")
	assert.Equal(t, domain.StatusClosed, ts[0].Status)
	b, err := os.ReadFile(filepath.Join(h.dir, "deployed"))
	require.NoError(t, err)
	assert.Equal(t, "deploy bbb\n", string(b))

	fireTriggerEvents(ctx, h, workflowRunItem("d4", "master", "success", "ccc"))
	assert.Len(t, triggerTickets(t, h.st, "green"), 2, "a new commit fires again")
	assert.Empty(t, triggerTickets(t, h.st, "red"), "success does not match red")
}

// TestEventTriggerFallback: an event and the fallback poll of the same
// thing fire once (the check key dedups); the poll runs only every
// fallback; with no event the poll still fires.
func TestEventTriggerFallback(t *testing.T) {
	t.Parallel()
	h := newEventTriggerHarness(t, eventTriggerYAML)
	ctx := t.Context()
	redKey := "sha1"
	h.runCheck = func(_ context.Context, cmd string) (triggers.CommandRun, error) {
		if cmd == "red-check" && redKey != "" {
			return triggers.CommandRun{Stdout: redKey + "\n"}, nil
		}
		return triggers.CommandRun{Exit: "code 1"}, nil
	}

	fireTriggerEvents(ctx, h, workflowRunItem("d1", "master", "failure", "sha1"))
	require.Len(t, triggerTickets(t, h.st, "red"), 1, "event fires")
	h.svc.Triggers.Run(ctx, h.cfg)
	assert.Len(t, triggerTickets(t, h.st, "red"), 1, "the poll of the same key does not fire again")

	// Close it; a new failure arrives with no event. The poll waits for
	// the fallback interval.
	red := triggerTickets(t, h.st, "red")[0]
	storetest.Close(t, h.st, red.ID, "done")
	redKey = "sha2"
	h.svc.Triggers.Run(ctx, h.cfg)
	assert.Len(t, triggerTickets(t, h.st, "red"), 1, "within fallback: no poll")
	h.clk.Advance(11 * time.Minute)
	h.svc.Triggers.Run(ctx, h.cfg)
	assert.Len(t, triggerTickets(t, h.st, "red"), 2, "fallback poll fires without an event")
}

// TestEventTriggerCommandFails: a failing command leaves one open
// needs-human record that holds the trigger.
func TestEventTriggerCommandFails(t *testing.T) {
	t.Parallel()
	h := newEventTriggerHarness(t, eventTriggerYAML)
	ctx := t.Context()
	push := func(id, sha string) domain.InboxItem {
		p, _ := json.Marshal(map[string]any{"ref": "refs/heads/broken", "after": sha})
		return domain.InboxItem{Source: "github", DeliveryID: id, Kind: "push", RepoOrTeam: "acme/app", Payload: p}
	}

	fireTriggerEvents(ctx, h, push("p1", "s1"))
	ts := triggerTickets(t, h.st, "broken")
	require.Len(t, ts, 1)
	assert.Equal(t, domain.StatusOpen, ts[0].Status)
	assert.Contains(t, ts[0].Labels, triggers.NeedsHumanLabel)

	fireTriggerEvents(ctx, h, push("p2", "s2"))
	assert.Len(t, triggerTickets(t, h.st, "broken"), 1, "held while the failure is open")
	h.svc.Triggers.Run(ctx, h.cfg)
	assert.Len(t, triggerTickets(t, h.st, "broken"), 1, "no when: never polled")
}

// TestTriggerCommandOffTick (JOB-103): a trigger command runs outside the
// pass via offpass.Calls. The pass files its record and returns; the record
// holds the trigger while the command runs and is closed when it ends.
func TestTriggerCommandOffTick(t *testing.T) {
	t.Parallel()
	const cmdYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
triggers:
  cmd:
    when: {open_below: 100}
    command: {run: "cat go; echo ran"}
`
	h := newEventTriggerHarness(t, cmdYAML)
	h.off.Start = h.wg.Go
	ctx := t.Context()

	fifo := filepath.Join(h.dir, "go")
	require.NoError(t, exec.CommandContext(ctx, "mkfifo", fifo).Run())

	h.svc.Triggers.Run(ctx, h.cfg)
	rs := triggerTickets(t, h.st, "cmd")
	require.Len(t, rs, 1, "the pass files the record without waiting")
	assert.Equal(t, domain.StatusOpen, rs[0].Status)

	h.svc.Triggers.Run(ctx, h.cfg)
	assert.Len(t, triggerTickets(t, h.st, "cmd"), 1, "the open record holds the trigger")

	require.NoError(t, os.WriteFile(fifo, nil, 0o600))
	h.wg.Wait()
	rs = triggerTickets(t, h.st, "cmd")
	require.Len(t, rs, 1)
	assert.Equal(t, domain.StatusClosed, rs[0].Status)
}
