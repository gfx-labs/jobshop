package control

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// intake is a scan trigger used for intake with key_prefix review
// (JOB-95); plain watches the same signal with the default prefix. intake
// sorts first, so it wins a subject both see.
const scanPrefixYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plan: {agent: fake, dir: %[1]q}
workflows:
  pr-review:
    vars: [subject]
    steps: [{id: review, pool: plan, retries: 0, title: "Review {{.subject}}", prompt: p}]
  plain-check:
    vars: [subject]
    steps: [{id: check, pool: plan, retries: 0, title: "Plain {{.subject}}", prompt: p}]
triggers:
  intake:
    when:
      scan:
        - {signal: review_requested, check: 'cat %[1]s/reviews'}
    run: {workflow: pr-review, key_prefix: review, vars: {subject: "{{.subject}}"}}
    cooldown: 10m
    max_runs: 2
  plain:
    when:
      scan:
        - {signal: review_requested, check: 'cat %[1]s/plain'}
    run: {workflow: plain-check, vars: {subject: "{{.subject}}"}}
`

// TestScanKeyPrefix (JOB-95): a key_prefix trigger keys and titles its
// runs review:<signal>:<subject>, they are still scan runs, and
// cooldown and max_runs apply to them.
func TestScanKeyPrefix(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, scanPrefixYAML)
	ctx := t.Context()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "reviews"), []byte("5@abc review requested\n"), 0o600))

	res, err := c.triggerList(ctx, scope{admin: true}, struct{}{})
	require.NoError(t, err)
	for _, in := range res.([]rpc.TriggerInfo) {
		if in.Name == "intake" {
			assert.Equal(t, []string{"review:review_requested:5@abc"}, in.Findings)
		}
	}

	c.runTriggers(t.Context(), c.config())
	rs := triggerTickets(t, c, "intake")
	require.Len(t, rs, 1)
	assert.Equal(t, []string{"review:review_requested:5@abc"}, scanRunKeys(t, c, "intake"))
	assert.Equal(t, "Run pr-review review:review_requested:5@abc", rs[0].Title)
	assert.Equal(t, "intake/review:review_requested:5@abc", metaString(rs[0].Meta, triggerPack, "key"))
	assert.Equal(t, "review_requested:5@abc", metaString(rs[0].Meta, triggerPack, findingMetaKey))
	assert.True(t, triggers.IsScanRun(rs[0]), "a prefixed run is a scan run")

	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triggerTickets(t, c, "intake"), 1, "open run holds the key")

	closeRun := func(run domain.Ticket) {
		t.Helper()
		steps, err := store.Children(ctx, c.store, run.ID)
		require.NoError(t, err)
		_, err = store.Close(ctx, c.store, "admin", steps[0].ID, nil, "done")
		require.NoError(t, err)
		c.completeRun(ctx, run.ID)
	}
	closeRun(rs[0])
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triggerTickets(t, c, "intake"), 1, "cooldown")
	clk.advance(11 * time.Minute)
	c.runTriggers(t.Context(), c.config())
	rs, err = c.store.List(ctx, store.Filter{Kind: domain.KindRun, MetaPack: triggerPack, MetaKey: "name", MetaValue: "intake", Order: store.OrderNewest})
	require.NoError(t, err)
	require.Len(t, rs, 2, "past the cooldown")
	closeRun(rs[0])
	clk.advance(11 * time.Minute)
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triggerTickets(t, c, "intake"), 2, "max_runs 2")
}

// TestScanKeyPrefixHold (JOB-95, #704): the cross-trigger hold is on the
// signal and subject, so a prefixed trigger and a default one share it.
func TestScanKeyPrefixHold(t *testing.T) {
	t.Parallel()
	c, _, dir := scanControllerYAML(t, scanPrefixYAML)
	ctx := t.Context()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "reviews"), []byte("5@abc\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "plain"), []byte("5@abc\n9@fed\n"), 0o600))

	c.runTriggers(t.Context(), c.config())
	assert.Equal(t, []string{"review:review_requested:5@abc"}, scanRunKeys(t, c, "intake"))
	assert.Equal(t, []string{"scan:review_requested:9@fed"}, scanRunKeys(t, c, "plain"),
		"5@abc is held by intake's open run under another prefix")
	res, err := c.triggerList(ctx, scope{admin: true}, struct{}{})
	require.NoError(t, err)
	for _, in := range res.([]rpc.TriggerInfo) {
		if in.Name == "plain" {
			assert.Contains(t, in.Why, "scan:review_requested:5@abc: run ")
		}
	}
}

// review is a scan trigger woken by review requests (JOB-72). Its check
// logs the PR it was asked about and lists the reviews file, narrowed to
// that PR on an event. plain has no on: and is polled every tick.
const scanEventYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  plan: {agent: fake, dir: %[1]q}
workflows:
  pr-review:
    vars: [subject]
    steps: [{id: review, pool: plan, title: "Review {{.subject}}", prompt: p}]
  plain-check:
    vars: [subject]
    steps: [{id: check, pool: plan, title: "Plain {{.subject}}", prompt: p}]
triggers:
  review:
    on:
      - github: {event: pull_request, action: review_requested}
    fallback: 15m
    when:
      scan:
        - signal: review_requested
          check: 'echo "pr={{.event.pr}} branch={{.event.branch}}" >> %[1]s/seen; grep "^{{.event.pr}}" %[1]s/reviews'
    run: {workflow: pr-review, vars: {subject: "{{.subject}}"}}
  plain:
    when:
      scan:
        - {signal: plain, check: 'echo x >> %[1]s/seen-plain; cat %[1]s/plain'}
    run: {workflow: plain-check, vars: {subject: "{{.subject}}"}}
`

// pullRequest is an admitted pull_request delivery.
func pullRequest(delivery, action string, n int, branch, sha string) domain.InboxItem {
	p, _ := json.Marshal(map[string]any{
		"action":       action,
		"number":       n,
		"pull_request": map[string]any{"head": map[string]any{"ref": branch, "sha": sha}},
	})
	return domain.InboxItem{Source: "github", DeliveryID: delivery, Kind: "pull_request", RepoOrTeam: "acme/app", Number: int64(n), Payload: p}
}

func scanRunKeys(t *testing.T, c *Controller, trigger string) []string {
	t.Helper()
	var keys []string
	for _, r := range triggerTickets(t, c, trigger) {
		f, err := domain.DecodeFields[domain.RunFields](r)
		require.NoError(t, err)
		keys = append(keys, f.Key)
	}
	return keys
}

func readLines(t *testing.T, p string) []string {
	t.Helper()
	b, err := os.ReadFile(p)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

// TestScanTriggerOn (JOB-72): an event runs the signal check at once with
// the event's fields, the fallback poll does not fire the same subject
// again, and the poll alone still fires a new one.
func TestScanTriggerOn(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, scanEventYAML)
	seen := filepath.Join(dir, "seen")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "reviews"), []byte("5@abc review requested\n7@def review requested\n"), 0o600))

	fireEvents(c, pullRequest("d1", "closed", 5, "feat", "abc"))
	assert.Empty(t, scanRunKeys(t, c, "review"), "other action: no check")
	assert.Empty(t, readLines(t, seen))

	fireEvents(c, pullRequest("d2", "review_requested", 5, "feat;rm -rf x", "abc"))
	assert.Equal(t, []string{"scan:review_requested:5@abc"}, scanRunKeys(t, c, "review"), "the event narrows the check to its PR")
	assert.Equal(t, []string{"pr=5 branch="}, readLines(t, seen), "event fields reach the check; unsafe ones are empty")

	c.runTriggers(t.Context(), c.config()) // first poll
	assert.ElementsMatch(t, []string{"scan:review_requested:5@abc", "scan:review_requested:7@def"}, scanRunKeys(t, c, "review"),
		"the poll lists every PR; 5 already has a run")
	assert.Equal(t, []string{"pr=5 branch=", "pr= branch="}, readLines(t, seen))

	require.NoError(t, os.WriteFile(filepath.Join(dir, "reviews"), []byte("5@abc\n7@def\n9@fed\n"), 0o600))
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, scanRunKeys(t, c, "review"), 2, "within fallback: not polled")
	assert.Len(t, readLines(t, seen), 2, "the check did not run")

	clk.advance(16 * time.Minute)
	c.runTriggers(t.Context(), c.config())
	assert.Contains(t, scanRunKeys(t, c, "review"), "scan:review_requested:9@fed", "the fallback poll fires without an event")
	assert.Len(t, scanRunKeys(t, c, "review"), 3)
}

// TestScanTriggerNoOn: without on:, a scan trigger is polled every tick
// as before, and its check is run as written.
func TestScanTriggerNoOn(t *testing.T) {
	t.Parallel()
	c, _, dir := scanControllerYAML(t, scanEventYAML)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "plain"), []byte("a\n"), 0o600))
	c.runTriggers(t.Context(), c.config())
	c.runTriggers(t.Context(), c.config())
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, readLines(t, filepath.Join(dir, "seen-plain")), 3, "checked every tick")
	assert.Equal(t, []string{"scan:plain:a"}, scanRunKeys(t, c, "plain"))
	fireEvents(c, pullRequest("d1", "review_requested", 5, "feat", "abc"))
	assert.Len(t, readLines(t, filepath.Join(dir, "seen-plain")), 3, "no on: is not woken by events")
}

// TestTriggerDurationMetric (#1292): each trigger run in the trigger step
// records a jobshop.trigger.duration sample named by the trigger, timed on
// the host clock.
func TestTriggerDurationMetric(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, clk, _ := offTickController(t, slowTriggerYAML, &log)
	c.store = clockStore{Store: c.store, clk: clk, trigger: "molasses", cost: 3 * time.Second}

	c.testTriggerPass(t)

	rec := httptest.NewRecorder()
	c.metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := rec.Body.String()
	assert.Regexp(t, `jobshop_trigger_duration_seconds_count\{[^}]*trigger="molasses"[^}]*\} 1`, out)
	assert.Regexp(t, `jobshop_trigger_duration_seconds_sum\{[^}]*trigger="molasses"[^}]*\} 3\n`, out)
	assert.Regexp(t, `jobshop_trigger_duration_seconds_count\{[^}]*trigger="quick"[^}]*\} 1`, out)
	assert.Regexp(t, `jobshop_trigger_duration_seconds_sum\{[^}]*trigger="quick"[^}]*\} 0\n`, out)
}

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
      check: cat red 2>/dev/null | grep .
    ticket: {title: "master red", pool: dev}
  broken:
    on:
      - github: {event: push, branch: broken}
    command:
      run: echo nope; exit 3
`

// workflowRun is an admitted workflow_run delivery.
func workflowRun(delivery, branch, conclusion, sha string) domain.InboxItem {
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

func triggerTickets(t *testing.T, c *Controller, name string) []domain.Ticket {
	t.Helper()
	ts, err := c.store.List(t.Context(), store.Filter{MetaPack: triggerPack, MetaKey: "name", MetaValue: name})
	require.NoError(t, err)
	return ts
}

// fireEvents runs what triggerEvents runs in the background, in line.
func fireEvents(c *Controller, items ...domain.InboxItem) {
	trs := c.config().Triggers
	for _, it := range items {
		ev := triggers.EventOf(it)
		for name, tr := range trs {
			if len(tr.On) > 0 && triggers.On(tr, ev) {
				c.triggerEngine().OnEvent(c.ctx, c.config(), name, tr, ev)
			}
		}
	}
}

// TestEventTrigger (JOB-62): a matching event fires once per commit,
// a repeat does nothing, a non-matching one does nothing, and the
// command sees the event fields.
func TestEventTrigger(t *testing.T) {
	t.Parallel()
	c, _, dir := scanControllerYAML(t, eventTriggerYAML)

	fireEvents(c, workflowRun("d1", "feature", "success", "aaa"))
	assert.Empty(t, triggerTickets(t, c, "green"), "other branch")

	fireEvents(c, workflowRun("d2", "master", "success", "bbb"), workflowRun("d3", "master", "success", "bbb"))
	ts := triggerTickets(t, c, "green")
	require.Len(t, ts, 1, "a redelivery of the same commit fires once")
	assert.Equal(t, domain.StatusClosed, ts[0].Status)
	b, err := os.ReadFile(filepath.Join(dir, "deployed"))
	require.NoError(t, err)
	assert.Equal(t, "deploy bbb\n", string(b))

	fireEvents(c, workflowRun("d4", "master", "success", "ccc"))
	assert.Len(t, triggerTickets(t, c, "green"), 2, "a new commit fires again")
	assert.Empty(t, triggerTickets(t, c, "red"), "success does not match red")
}

// TestEventTriggerFallback: an event and the fallback poll of the same
// thing fire once (the check key dedups); the poll runs only every
// fallback; with no event the poll still fires.
func TestEventTriggerFallback(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, eventTriggerYAML)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "red"), []byte("sha1\n"), 0o600))
	c.root = config.Root{Dir: dir}

	fireEvents(c, workflowRun("d1", "master", "failure", "sha1"))
	require.Len(t, triggerTickets(t, c, "red"), 1, "event fires")
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triggerTickets(t, c, "red"), 1, "the poll of the same key does not fire again")

	// Close it; a new failure arrives with no event. The poll waits for
	// the fallback interval.
	red := triggerTickets(t, c, "red")[0]
	_, err := store.Close(t.Context(), c.store, "admin", red.ID, nil, "done")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "red"), []byte("sha2\n"), 0o600))
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triggerTickets(t, c, "red"), 1, "within fallback: no poll")
	clk.advance(11 * time.Minute)
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triggerTickets(t, c, "red"), 2, "fallback poll fires without an event")
}

// TestEventTriggerCommandFails: a failing command leaves one open
// needs-human record that holds the trigger.
func TestEventTriggerCommandFails(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, eventTriggerYAML)
	push := func(id, sha string) domain.InboxItem {
		p, _ := json.Marshal(map[string]any{"ref": "refs/heads/broken", "after": sha})
		return domain.InboxItem{Source: "github", DeliveryID: id, Kind: "push", RepoOrTeam: "acme/app", Payload: p}
	}
	fireEvents(c, push("p1", "s1"))
	ts := triggerTickets(t, c, "broken")
	require.Len(t, ts, 1)
	assert.Equal(t, domain.StatusOpen, ts[0].Status)
	assert.Contains(t, ts[0].Labels, needsHumanLabel)
	fireEvents(c, push("p2", "s2"))
	assert.Len(t, triggerTickets(t, c, "broken"), 1, "held while the failure is open")
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triggerTickets(t, c, "broken"), 1, "no when: never polled")
}

func TestEventMatch(t *testing.T) {
	t.Parallel()
	ev := triggers.EventOf(workflowRun("d", "master", "success", "abc"))
	assert.Equal(t, "abc", ev["head_sha"])
	m := config.EventMatch{Event: "workflow_run", Workflow: "ci", Branch: "Master", Conclusion: "success", Repo: "acme/app"}
	assert.True(t, ev.Matches("github", m), "workflow by file name, case-insensitive")
	m.Workflow = "CI"
	assert.True(t, ev.Matches("github", m), "workflow by name")
	assert.False(t, ev.Matches("linear", m))
	m.Label = "x"
	assert.False(t, ev.Matches("github", m))
}

// lockedBuf is a log sink written from off-tick goroutines.
type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// offTickController is a finding controller that runs calls outside the
// tick as Run sets it up (JOB-103), logging to log, with metrics.
func offTickController(t *testing.T, yaml string, log io.Writer) (*Controller, *scanClock, string) {
	t.Helper()
	c, clk, dir := scanControllerYAML(t, yaml)
	c.root.Dir = dir
	c.log = slog.New(slog.NewTextHandler(log, nil))
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	c.backgroundChecks = true
	c.offWake = make(chan struct{}, 1)
	t.Cleanup(c.wg.Wait)
	return c, clk, dir
}

// testTriggerPass runs the trigger step of a tick under the tick lock, as
// tick does.
func (c *Controller) testTriggerPass(t *testing.T) {
	t.Helper()
	unlock := c.lockTick(t.Context(), "tick")
	defer unlock()
	c.runTriggers(t.Context(), c.config())
}

// TestLinearIntakeOffTick (JOB-103): the linear_issue_no_run read runs
// outside the tick. With Linear blocked, the trigger pass returns and a
// reload can take place; once Linear answers, the replay fires the run
// once.
func TestLinearIntakeOffTick(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var reads atomic.Int32
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "issue(id:") {
			_, _ = w.Write([]byte(linearContextReply(b)))
			return
		}
		reads.Add(1)
		<-release
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[{"identifier":"ENG-1","title":"t","url":"u","updatedAt":"2026-11-01T00:00:00Z","state":{"id":"s","name":"Todo","type":"unstarted"},"assignee":null,"labels":{"nodes":[{"name":"agent"}]}}],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	c, _, dir := offTickController(t, linearIntakeYAML, io.Discard)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_test\n"), 0o600))
	c.minter, c.linearURL = identity.NewMinter(), gql.URL
	runs := func() int {
		rs, err := c.store.List(t.Context(), store.Filter{Kind: domain.KindRun})
		require.NoError(t, err)
		return len(rs)
	}

	// Before JOB-103 this pass waited on Linear.
	c.testTriggerPass(t)
	assert.Equal(t, 0, runs())
	c.testTriggerPass(t)
	require.NoError(t, c.reload(), "reload while the read runs")

	close(release)
	c.wg.Wait() // the check job: read, replay, fire
	assert.Equal(t, 1, runs(), "the replay fires once the read is back")
	assert.Equal(t, int32(1), reads.Load(), "one read in flight, then the cache")
	c.testTriggerPass(t)
	assert.Equal(t, 1, runs())
	assert.Equal(t, int32(1), reads.Load())
}

const offTickCommandYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
triggers:
  slow-check:
    when: {check: "exec sleep 30", check_timeout: 100ms}
    ticket: {title: never, pool: dev}
  cmd:
    when: {open_below: 100}
    command: {run: "while [ ! -f go ]; do sleep 0.01; done; echo ran"}
`

// TestTriggerCommandOffTick (JOB-103): a trigger command runs outside the
// tick. The pass files its record and returns; the record holds the
// trigger while the command runs and is closed when it ends.
func TestTriggerCommandOffTick(t *testing.T) {
	t.Parallel()
	c, _, dir := offTickController(t, offTickCommandYAML, io.Discard)
	records := func() []domain.Ticket { return triggerTickets(t, c, "cmd") }
	c.testTriggerPass(t)
	rs := records()
	require.Len(t, rs, 1, "the pass files the record without waiting")
	assert.Equal(t, domain.StatusOpen, rs[0].Status)
	c.testTriggerPass(t)
	assert.Len(t, records(), 1, "the open record holds the trigger")

	require.NoError(t, os.WriteFile(filepath.Join(dir, "go"), nil, 0o600))
	c.wg.Wait()
	rs = records()
	require.Len(t, rs, 1)
	assert.Equal(t, domain.StatusClosed, rs[0].Status)
}

// TestOffTickTimeout (JOB-103): a check that runs out its timeout is
// logged and counted in jobshop.poller.timeouts by poller.
func TestOffTickTimeout(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, _ := offTickController(t, offTickCommandYAML, &log)
	tr := c.config().Triggers["slow-check"]
	unlock := c.lockTick(t.Context(), "tick")
	c.triggerEngine().RunChecked(t.Context(), c.config(), "slow-check", false, func(ctx context.Context, cfg *config.Config) {
		c.triggerEngine().RunTrigger(ctx, cfg, "slow-check", tr)
	})
	unlock()
	c.wg.Wait()
	assert.Empty(t, triggerTickets(t, c, "slow-check"))
	assert.Contains(t, log.String(), "off-pass call exceeded its timeout")
	assert.Contains(t, log.String(), "poller=check")

	rec := httptest.NewRecorder()
	c.metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Regexp(t, `jobshop_poller_timeouts_total\{[^}]*jobshop_poller="check"[^}]*\} 1`, rec.Body.String())
}
