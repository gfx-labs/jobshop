package control

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// tracingYAML has a trigger with a check command and a Linear intake
// scan trigger, so one pass runs an exec and an outbound HTTP call.
const tracingYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
identities:
  lin:
    kind: linear
    token_file: %[1]s/token
    workspace: acme
    teams: [ENG]
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
workflows:
  triage:
    vars: [signal, subject, detail]
    escalate_pool: plan
    steps:
      - {id: diagnose, pool: plan, retries: 1, title: "Finding", prompt: "x"}
triggers:
  probe:
    when:
      check: echo SECRET-SCRIPT-OUTPUT; exit 1
    ticket: {title: probe, pool: dev}
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: ENG, states: "Todo", labels: agent, poll: 5m}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

// TestTickTraces (JOB-105): one supervisor pass is a tick span with a
// child span per step; a trigger check is an exec span naming the command
// without its script; a call to Linear is an HTTP client span under the
// run_triggers step that shows the host and no query or token; and the
// step and outbound histograms record.
func TestTickTraces(t *testing.T) {
	t.Parallel()
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)

	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.WithoutCancel(t.Context())) })

	c, _, dir := scanControllerYAML(t, tracingYAML)
	testutil.WriteText(t, filepath.Join(dir, "token"), "lin_api_SECRET\n")
	c.minter, c.linearURL = identity.NewMinter(), gql.URL
	c.tracer = tp.Tracer("test")
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	c.ctx = telemetry.WithMetrics(t.Context(), m)
	c.store = store.Traced(c.store)

	c.tick()

	spans := exp.GetSpans()
	byName := map[string]tracetest.SpanStub{}
	for _, s := range spans {
		byName[s.Name] = s
	}
	tick, ok := byName["supervisor tick"]
	require.True(t, ok, "tick span")

	steps := []string{
		"sweep", "provider_pass", "probe_outages", "run_triggers", "place_steps", "supervise", "run_auto_steps",
		"report_orphans", "sweep_runs", "sweep_escalation_chats", "sweep_attention_chats",
		"sweep_batches", "sweep_linear_asks", "sweep_linear_agent_sessions",
	}
	for _, s := range steps {
		sp, ok := byName["tick "+s]
		if assert.True(t, ok, "step span %s", s) {
			assert.Equal(t, tick.SpanContext.SpanID(), sp.Parent.SpanID(), "%s is a child of the tick", s)
		}
	}

	// Housekeeping is not a tick step (JOB-197): it runs on its own, under
	// its own root span, and records its own histogram.
	for _, s := range housekeepingSteps {
		_, ok := byName["tick "+s]
		assert.False(t, ok, "%s is not a tick step", s)
	}
	c.housekeeping()
	spans = exp.GetSpans()
	byName = map[string]tracetest.SpanStub{}
	for _, s := range spans {
		byName[s.Name] = s
	}
	hk, ok := byName["housekeeping"]
	require.True(t, ok, "housekeeping span")
	assert.False(t, hk.Parent.IsValid(), "housekeeping is its own trace, not under the tick")
	for _, s := range housekeepingSteps {
		sp, ok := byName["housekeeping "+s]
		if assert.True(t, ok, "step span %s", s) {
			assert.Equal(t, hk.SpanContext.SpanID(), sp.Parent.SpanID(), "%s is a child of housekeeping", s)
		}
	}

	step := byName["tick run_triggers"]
	trig, ok := byName["trigger probe"]
	require.True(t, ok, "per-trigger span")
	assert.Equal(t, step.SpanContext.SpanID(), trig.Parent.SpanID())
	assert.Equal(t, "held", attrOf(trig, "jobshop.trigger.result"))

	exec, ok := byName["exec sh"]
	require.True(t, ok, "exec span for the trigger check")
	assert.Equal(t, trig.SpanContext.SpanID(), exec.Parent.SpanID(), "the check runs under its trigger")
	assert.Equal(t, "trigger-check", attrOf(exec, "jobshop.exec.label"))
	assert.Equal(t, "sh", attrOf(exec, "process.command"))
	assert.Equal(t, int64(1), intAttrOf(exec, "process.exit.code"))
	for _, kv := range exec.Attributes {
		assert.NotContains(t, kv.Value.String(), "SECRET-SCRIPT-OUTPUT", "the script and its output stay off the span")
	}

	var httpSpan tracetest.SpanStub
	for _, s := range spans {
		if strings.HasPrefix(s.Name, "HTTP ") {
			httpSpan = s
		}
	}
	require.NotEmpty(t, httpSpan.Name, "client span for the Linear call")
	assert.Equal(t, "linear", attrOf(httpSpan, "jobshop.outbound.kind"))
	assert.Contains(t, httpSpan.Name, strings.TrimPrefix(gql.URL, "http://"))
	assert.True(t, descends(spans, httpSpan, step), "the HTTP span nests under the run_triggers step")
	for _, kv := range httpSpan.Attributes {
		v := kv.Value.String()
		assert.NotContains(t, v, "lin_api_SECRET")
		assert.NotContains(t, v, "?")
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	assert.Contains(t, body, `jobshop_tick_step_duration_seconds_count{`)
	assert.Contains(t, body, `step="run_triggers"`)
	assert.Contains(t, body, `jobshop_housekeeping_duration_seconds_count{`)
	assert.Contains(t, body, `step="prune_inbox"`)
	assert.Contains(t, body, `jobshop_outbound_duration_seconds_count{`)
	assert.Contains(t, body, `kind="linear"`)
	assert.Contains(t, body, `jobshop_lock_wait_seconds_count{`)
}

// descends reports whether span is a descendant of ancestor.
func descends(spans tracetest.SpanStubs, span, ancestor tracetest.SpanStub) bool {
	for span.Parent.IsValid() {
		if span.Parent.SpanID() == ancestor.SpanContext.SpanID() {
			return true
		}
		i := slices.IndexFunc(spans, func(s tracetest.SpanStub) bool { return s.SpanContext.SpanID() == span.Parent.SpanID() })
		if i < 0 {
			return false
		}
		span = spans[i]
	}
	return false
}

func attrOf(s tracetest.SpanStub, key string) string {
	for _, kv := range s.Attributes {
		if kv.Key == attribute.Key(key) {
			return kv.Value.AsString()
		}
	}
	return ""
}

func intAttrOf(s tracetest.SpanStub, key string) int64 {
	for _, kv := range s.Attributes {
		if kv.Key == attribute.Key(key) {
			return kv.Value.AsInt64()
		}
	}
	return -1
}

func tracedController(t *testing.T, yaml string) (*Controller, *tracetest.InMemoryExporter) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.WithoutCancel(t.Context())) })
	c, _, _ := scanControllerYAML(t, yaml)
	c.tracer = tp.Tracer("test")
	return c, exp
}

// TestLockWaitNamesHolder (JOB-109): a wait for tickMu records who held
// it (kind and trigger), who waited, and links the holder's span.
func TestLockWaitNamesHolder(t *testing.T) {
	t.Parallel()
	c, exp := tracedController(t, eventTriggerYAML)
	c.lockSpanMin = time.Nanosecond // any wait gets a span; no real wait needed

	holderCtx, holderSpan := c.rootSpan(t.Context(), "trigger event red", attribute.String("jobshop.trigger", "red"))
	unlock := c.lockTickFor(holderCtx, "event", "red")

	// The waiter has read the holder when the hook fires; only then is the
	// lock released, so the wait is behind the event job.
	committed := make(chan struct{})
	c.lockWaitHook = func() { close(committed) }
	waiterCtx, waiterSpan := c.rootSpan(t.Context(), "config reload")
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.lockTick(waiterCtx, "tick")()
	}()
	<-committed
	unlock()
	<-done
	waiterSpan.End()
	holderSpan.End()

	var wait tracetest.SpanStub
	for _, s := range exp.GetSpans() {
		if s.Name == "wait tickMu" {
			wait = s
		}
	}
	require.NotEmpty(t, wait.Name, "the wait got a span")
	assert.Equal(t, "event", attrOf(wait, "jobshop.lock.for"), "the holder")
	assert.Equal(t, "red", attrOf(wait, "jobshop.lock.holder.trigger"))
	assert.Equal(t, "tick", attrOf(wait, "jobshop.lock.waiter"))
	require.Len(t, wait.Links, 1, "a link to the holder's span")
	assert.Equal(t, holderSpan.SpanContext().SpanID(), wait.Links[0].SpanContext.SpanID())
	assert.Equal(t, holderSpan.SpanContext().TraceID(), wait.Links[0].SpanContext.TraceID())
	assert.Equal(t, waiterSpan.SpanContext().SpanID(), wait.Parent.SpanID(), "the wait is a child of the waiter")

	// Released: the next lock has no holder to name.
	c.lockWaitHook = nil
	c.lockTick(t.Context(), "tick")()
	c.holderMu.Lock()
	assert.Empty(t, c.holder.who, "the holder is cleared on unlock")
	c.holderMu.Unlock()
}

// TestEventJobRootSpan (JOB-109): an event job runs in its own goroutine
// and gets its own root span naming the triggers, so what it does (waits,
// store calls, commands) belongs to a trace.
func TestEventJobRootSpan(t *testing.T) {
	t.Parallel()
	c, exp := tracedController(t, eventTriggerYAML)
	c.lockSpanMin = time.Nanosecond

	c.triggerEngine().Events([]domain.InboxItem{workflowRun("d1", "master", "success", "aaa")})
	c.wg.Wait()

	var job tracetest.SpanStub
	for _, s := range exp.GetSpans() {
		if s.Name == "trigger event green" {
			job = s
		}
	}
	require.NotEmpty(t, job.Name, "root span for the event job")
	assert.False(t, job.Parent.IsValid(), "a root span")
	assert.Equal(t, []string{"green"}, stringsOf(job, "jobshop.triggers"))
	assert.Len(t, triggerTickets(t, c, "green"), 1, "the job ran the trigger")
}

func stringsOf(s tracetest.SpanStub, key string) []string {
	for _, kv := range s.Attributes {
		if kv.Key == attribute.Key(key) {
			return kv.Value.AsStringSlice()
		}
	}
	return nil
}

type tickGaugeReads struct {
	store.Store
	ready, inProgress, needsHuman int
}

func (s *tickGaugeReads) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if f.Ready {
		s.ready++
	}
	if f.Status == domain.StatusInProgress {
		s.inProgress++
	}
	if f.Kind == domain.KindRun && f.State == domain.RunNeedsHuman {
		s.needsHuman++
	}
	return s.Store.List(ctx, f)
}

func TestTickGaugeReadsWithoutListener(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			c, _, _ := subController(t)
			c.metricsServing = enabled
			m, err := telemetry.NewMetrics()
			require.NoError(t, err)
			c.metrics = m
			t.Cleanup(func() { _ = m.Shutdown(context.Background()) })
			reads := &tickGaugeReads{Store: c.store}
			c.store = reads
			// A drained pass still heartbeats and sweeps runs, but does not
			// read ready work for scale decisions. Any ready read is a gauge.
			c.super.drain.Store(true)
			cfg := c.config()
			c.supervise(t.Context(), cfg, time.Minute)
			c.sweepRuns(t.Context(), cfg)
			assert.Equal(t, 1, reads.inProgress, "lease sweep input unchanged")
			rec := httptest.NewRecorder()
			m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if enabled {
				assert.Equal(t, len(cfg.Pools), reads.ready)
				assert.Equal(t, 2, reads.needsHuman, "sweep and gauge both read")
				assert.Contains(t, rec.Body.String(), "jobshop_tickets_ready")
			} else {
				assert.Zero(t, reads.ready)
				assert.Equal(t, 1, reads.needsHuman, "sweep still reads needs-human runs")
				assert.NotContains(t, rec.Body.String(), "jobshop_tickets_ready")
			}
		})
	}
}
