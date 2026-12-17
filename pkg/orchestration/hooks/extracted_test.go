package hooks

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckStepOutput(t *testing.T) {
	t.Parallel()
	schema := map[string]any{"type": "object", "properties": map[string]any{"n": map[string]any{"type": "integer"}}, "required": []any{"n"}}
	require.NoError(t, CheckStepOutput(0, schema, map[string]any{"n": 1}))
	err := CheckStepOutput(0, schema, map[string]any{"n": "x"})
	require.ErrorContains(t, err, "step output")
	require.Error(t, CheckStepOutput(0, schema, map[string]any{}), "required key missing")
	require.NoError(t, CheckStepOutput(0, nil, map[string]any{"anything": true}), "no schema accepts any output")

	// The size limit applies with or without a schema; 0 is the default.
	big := map[string]any{"s": "0123456789"}
	require.ErrorContains(t, CheckStepOutput(8, nil, big), "exceeds 8 bytes")
	require.NoError(t, CheckStepOutput(0, nil, big))
}

func step(id, status, resolution string, rev int64, fields domain.StepFields) domain.Ticket {
	f, _ := json.Marshal(fields)
	return domain.Ticket{ID: id, Kind: domain.KindStep, Pool: "dev", Status: domain.Status(status), Resolution: resolution, Revision: rev, Fields: f}
}

func runTicket(t *testing.T, rf domain.RunFields) (domain.Ticket, domain.RunFields) {
	t.Helper()
	f, err := json.Marshal(rf)
	require.NoError(t, err)
	return domain.Ticket{ID: "run1", Kind: domain.KindRun, Project: "js", Revision: 3, Fields: f}, rf
}

func TestStepInput(t *testing.T) {
	t.Parallel()
	tk := step("s1", "closed", "done", 2, domain.StepFields{Step: "a", Outcome: "ok", Failures: 1, Retries: 2, StructuredOutput: map[string]any{"k": "v"}})
	got, err := StepInput(tk)
	require.NoError(t, err)
	assert.Equal(t, Step{ID: "a", TicketID: "s1", Pool: "dev", Status: "closed", Resolution: "done", Outcome: "ok", Output: map[string]any{"k": "v"}, Failures: 1, Retries: 2}, got)
}

// TestRunDue: on_start while no batch is applied, then the first finished
// step whose revision was not completed, with a key that changes with the
// step revision and the automation version.
func TestRunDue(t *testing.T) {
	t.Parallel()
	auto := &domain.RunAutomation{OnStart: "start", OnStepCompleted: "done", Digest: "d"}
	run, rf := runTicket(t, domain.RunFields{Workflow: "w", Key: "k", State: domain.RunRunning, Automation: auto})
	a := step("sa", "closed", "done", 5, domain.StepFields{Step: "a"})
	b := step("sb", "open", "", 1, domain.StepFields{Step: "b"})
	children := []domain.Ticket{a, b, {ID: "note", Kind: domain.KindTask, Revision: 9}}

	key, in, ok, err := RunDue(run, rf, children, "parent")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "run1/start", key)
	assert.Equal(t, "start", in.Entry)
	assert.Equal(t, "parent", in.ParentInvocation)
	assert.Equal(t, "d", in.Digest)
	assert.Equal(t, map[string]int64{"run1": 3, "sa": 5, "sb": 1, "note": 9}, in.ReadSet, "every child is in the read set, steps or not")
	require.Len(t, in.RunInput.Steps, 2, "only steps are in the snapshot")
	assert.Empty(t, in.Step)

	// After the first batch: the finished, uncompleted step is due.
	auto.Version = 1
	key, in, ok, err = RunDue(run, rf, children, "")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "run1/step/sa/5/1", key)
	assert.Equal(t, "done", in.Entry)
	assert.Equal(t, "sa", in.Step)
	assert.Equal(t, int64(5), in.StepRevision)
	require.NotNil(t, in.StepInput)
	assert.Equal(t, "a", in.StepInput.ID)

	// Completed at this revision: nothing is due. A new revision is.
	auto.Completed = map[string]int64{"sa": 5}
	_, _, ok, err = RunDue(run, rf, children, "")
	require.NoError(t, err)
	assert.False(t, ok)
	children[0].Revision = 6
	key, _, ok, err = RunDue(run, rf, children, "")
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, "run1/step/sa/6/1", key)

	// A skipped step counts as finished; an open one never does.
	children[0] = step("sa", "closed", domain.StepSkipped, 7, domain.StepFields{Step: "a"})
	_, _, ok, _ = RunDue(run, rf, children, "")
	assert.True(t, ok)
	children[0] = step("sa", "open", "", 7, domain.StepFields{Step: "a"})
	_, _, ok, _ = RunDue(run, rf, children, "")
	assert.False(t, ok)

	// A workflow with no on_start has nothing due at version 0.
	auto.Version, auto.OnStart = 0, ""
	_, _, ok, _ = RunDue(run, rf, children, "")
	assert.False(t, ok)
}

func TestRetryAfter(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	assert.Zero(t, RetryAfter("", now))
	assert.Equal(t, 7*time.Second, RetryAfter(" 7 ", now))
	assert.Zero(t, RetryAfter("-3", now))
	assert.Equal(t, 90*time.Second, RetryAfter(now.Add(90*time.Second).Format(http.TimeFormat), now))
	assert.Zero(t, RetryAfter(now.Add(-time.Minute).Format(http.TimeFormat), now), "a past date")
	assert.Zero(t, RetryAfter("soon", now))
}

// newWorker runs the host's goroutines on wg and counts enqueue and
// process calls. process answers from results in order, then false.
func newWorker(ctx context.Context, wg *sync.WaitGroup, enqueue func(context.Context) error, process func(context.Context) (bool, error)) *Worker {
	return &Worker{
		Go:      func(f func()) { wg.Go(f) },
		Context: func() context.Context { return ctx },
		Enqueue: enqueue, Process: process, Log: slog.New(slog.DiscardHandler),
	}
}

// TestWorkerDrain: one Kick enqueues, processes until nothing is left,
// and enqueues again after each processed invocation.
func TestWorkerDrain(t *testing.T) {
	t.Parallel()
	var wg sync.WaitGroup
	var enqueued, processed int
	left := 3
	w := newWorker(t.Context(), &wg,
		func(context.Context) error { enqueued++; return nil },
		func(context.Context) (bool, error) {
			if left == 0 {
				return false, nil
			}
			left--
			processed++
			return true, nil
		})
	w.Kick()
	wg.Wait()
	assert.Equal(t, 3, processed)
	assert.Equal(t, 4, enqueued, "once at the start, then after each processed invocation")
}

// TestWorkerBudget: a queue longer than the budget keeps draining in a
// follow-up run instead of stopping.
func TestWorkerBudget(t *testing.T) {
	t.Parallel()
	var wg sync.WaitGroup
	left := 2*drainBudget + 5
	var processed int
	w := newWorker(t.Context(), &wg,
		func(context.Context) error { return nil },
		func(context.Context) (bool, error) {
			if left == 0 {
				return false, nil
			}
			left--
			processed++
			return true, nil
		})
	w.Kick()
	wg.Wait()
	assert.Equal(t, 2*drainBudget+5, processed)
}

// TestWorkerKickWhileRunning: a Kick during a drain makes it go round
// again, and never runs two drains at once.
func TestWorkerKickWhileRunning(t *testing.T) {
	t.Parallel()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var active, maxActive, passes int
	inside := make(chan struct{})
	release := make(chan struct{})
	w := newWorker(t.Context(), &wg,
		func(context.Context) error {
			mu.Lock()
			active++
			maxActive = max(maxActive, active)
			passes++
			first := passes == 1
			mu.Unlock()
			if first {
				close(inside)
				<-release
			}
			return nil
		},
		func(context.Context) (bool, error) {
			mu.Lock()
			active--
			mu.Unlock()
			return false, nil
		})
	w.Kick()
	<-inside
	w.Kick() // while the first drain is inside Enqueue
	w.Kick()
	close(release)
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 1, maxActive)
	assert.Equal(t, 2, passes, "the kicks during the drain collapse into one more pass")
}

func TestWorkerErrorsAndStop(t *testing.T) {
	t.Parallel()
	var wg sync.WaitGroup
	calls := 0
	w := newWorker(t.Context(), &wg,
		func(context.Context) error { return nil },
		func(context.Context) (bool, error) { calls++; return false, errors.New("boom") })
	w.Kick()
	wg.Wait()
	assert.Equal(t, 1, calls, "an error ends the drain")

	// An ended context makes Kick a no-op.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	called := false
	w = newWorker(ctx, &wg, func(context.Context) error { called = true; return nil }, nil)
	w.Kick()
	wg.Wait()
	assert.False(t, called)

	// So does a host with no context yet.
	w = newWorker(t.Context(), &wg, func(context.Context) error { called = true; return nil }, nil)
	w.Context = func() context.Context { return nil }
	w.Kick()
	wg.Wait()
	assert.False(t, called)
}

// putCollection keeps records in memory and counts the calls that write.
// The Collection methods it does not define panic: Put does not use them.
type putCollection struct {
	store.Collection
	recs          map[string]store.Record
	puts, updates int
}

type putStore struct {
	store.Store
	col *putCollection
}

func (s putStore) Collection(context.Context, store.CollectionSpec) (store.Collection, error) {
	return s.col, nil
}

func (c *putCollection) Get(_ context.Context, key string) (store.Record, error) {
	if r, ok := c.recs[key]; ok {
		return r, nil
	}
	return store.Record{}, domain.ErrNotFound
}

func (c *putCollection) Put(_ context.Context, r store.Record) (store.Record, bool, error) {
	c.puts++
	if old, ok := c.recs[r.Key]; ok {
		return old, false, nil
	}
	c.recs[r.Key] = r
	return r, true, nil
}

func (c *putCollection) Update(_ context.Context, r store.Record) (store.Record, error) {
	c.updates++
	c.recs[r.Key] = r
	return r, nil
}

// TestPutRepeatSkipsWrite (#1288): offering an invocation that exists and
// is not superseded or retrying makes no store write, so a trigger that
// offers it every tick does not queue for the SQLite writer.
func TestPutRepeatSkipsWrite(t *testing.T) {
	t.Parallel()
	col := &putCollection{recs: map[string]store.Record{}}
	e := New(putStore{col: col}, nil, t.TempDir(), time.Now, slog.New(slog.DiscardHandler))
	in := Invocation{Trigger: "scan", Entry: "triggers.star:start"}

	require.NoError(t, e.Put(t.Context(), "k", in))
	assert.Equal(t, 1, col.puts, "the first offer is written")
	for range 5 {
		require.NoError(t, e.Put(t.Context(), "k", in))
	}
	assert.Equal(t, 1, col.puts, "repeats read only")

	// A retried invocation is still refreshed.
	key := hookKey("k")
	rec := col.recs[key]
	rec.State = "retry"
	col.recs[key] = rec
	require.NoError(t, e.Put(t.Context(), "k", in))
	assert.Equal(t, 1, col.updates)
	assert.Equal(t, "pending", col.recs[key].State)
}

// unknownCall seeds the journal as a restart leaves it: the call was
// recorded as started and never finished (#1380).
func unknownCall(t *testing.T, capability string) (*putCollection, *Engine, context.Context, automation.Observation) {
	t.Helper()
	col := &putCollection{recs: map[string]store.Record{}}
	e := New(putStore{col: col}, nil, t.TempDir(), time.Now, slog.New(slog.DiscardHandler))
	ctx := context.WithValue(t.Context(), hookCallContextKey{}, hookCallContext{engine: e, invocation: "inv", attempt: 1})
	o := automation.Observation{Index: 1, Phase: "started", Capability: capability, InputDigest: "d"}
	require.NoError(t, observeHookCall(ctx, o))
	require.Equal(t, "UNKNOWN", col.recs["inv/1"].State)
	ctx = context.WithValue(t.Context(), hookCallContextKey{}, hookCallContext{engine: e, invocation: "inv", attempt: 2})
	return col, e, ctx, o
}

// A read that a restart cut short runs again on the next attempt instead of
// failing the hook and leaving a red master unhandled.
func TestReplayRunsUnfinishedRead(t *testing.T) {
	t.Parallel()
	for _, capability := range []string{"github.get", "tickets", "runs", "sessions"} {
		col, _, ctx, o := unknownCall(t, capability)
		_, found, err := replayHookCall(ctx, o)
		require.NoError(t, err, capability)
		assert.False(t, found, capability)

		o.StartedAt = time.Now()
		require.NoError(t, observeHookCall(ctx, o), capability)
		assert.Equal(t, 1, col.updates, capability)
		assert.Contains(t, string(col.recs["inv/1"].Value), `"attempt":2`, capability)
	}
}

// An arbitrary-URL GET, write or shell call with no recorded result may have had its effect, so
// it still needs reconciling, and the error says why.
func TestReplayRefusesUnfinishedWrite(t *testing.T) {
	t.Parallel()
	for _, capability := range []string{"http.get", "http.request", "github.post", "shell", "github.graphql"} {
		_, _, ctx, o := unknownCall(t, capability)
		_, _, err := replayHookCall(ctx, o)
		require.ErrorContains(t, err, "UNKNOWN", capability)
		require.ErrorContains(t, observeHookCall(ctx, o), "already observed", capability)
	}
}

type resolveAuthHost struct {
	Host
	resolve func(context.Context, string) (automation.Credential, error)
}

func (h resolveAuthHost) ResolveAuth(ctx context.Context, name string) (automation.Credential, error) {
	return h.resolve(ctx, name)
}

func TestHookResolveAuth(t *testing.T) {
	t.Parallel()
	_, err := hookResolveAuth(t.Context(), "jira")
	require.ErrorContains(t, err, "no durable invocation")

	want := automation.Credential{
		Origins: []string{"https://jira.example"},
		Headers: map[string]string{"Authorization": "Bearer tok"},
		Secrets: []string{"tok"},
	}
	e := New(nil, resolveAuthHost{resolve: func(_ context.Context, name string) (automation.Credential, error) {
		assert.Equal(t, "jira", name)
		return want, nil
	}}, t.TempDir(), time.Now, slog.New(slog.DiscardHandler))
	ctx := context.WithValue(t.Context(), hookCallContextKey{}, hookCallContext{engine: e, invocation: "inv", attempt: 1})
	got, err := hookResolveAuth(ctx, "jira")
	require.NoError(t, err)
	assert.Equal(t, want, got)
}
