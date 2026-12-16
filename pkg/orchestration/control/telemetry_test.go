package control_test

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// startMetrics prepares a pool root with /metrics enabled; calling the
// returned start function starts the controller, waits for the listener
// and registers cleanup.
func startMetrics(t *testing.T, opt control.Options) (config.Root, func() (*rpc.Client, string)) {
	t.Helper()
	addr := make(chan string, 1)
	opt.MetricsReady = func(a string) { addr <- a }
	root, run := poolRootOpt(t, "1m", opt)
	appendConfig(t, root, "telemetry:\n  metrics_listen: 127.0.0.1:0\n")
	return root, func() (*rpc.Client, string) {
		t.Helper()
		t.Cleanup(run())
		select {
		case a := <-addr:
			return dial(t, root.AdminSocket()), "http://" + a + "/metrics"
		case <-time.After(10 * time.Second):
			t.Fatal("metrics not served")
			return nil, ""
		}
	}
}

func scrapeMetrics(t *testing.T, url string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	return string(b)
}

// TestMetrics serves /metrics from the controller and checks that a pool
// run produces the starting series.
func TestMetrics(t *testing.T) {
	root, start := startMetrics(t, control.Options{})
	admin, url := start()
	createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})

	// The fake agent closes its ticket inside the turn, so closes_total can
	// appear a scrape before turns_total (#73). Wait for every series.
	wants := []string{
		`jobshop_closes_total{jobshop_kind="task",jobshop_pool="dev",jobshop_resolution="done"`,
		`jobshop_claims_total{jobshop_pool="dev"`,
		`jobshop_sessions{jobshop_pool="dev",jobshop_session_state="idle"`,
		`jobshop_tickets_ready{jobshop_pool="dev",jobshop_project="js"`,
		`jobshop_rpc_duration_seconds_bucket{`,
		`rpc_method="ticket.create"`,
		`jobshop_turns_total{jobshop_pool="dev",jobshop_turn_stop_reason="end_turn"`,
	}
	var body string
	passEventually(t, root.Dir, func() bool {
		body = scrapeMetrics(t, url)
		for _, want := range wants {
			if !strings.Contains(body, want) {
				return false
			}
		}
		return true
	}, "metrics series")
	for _, want := range wants {
		assert.Contains(t, body, want)
	}
}

// TestSessionsEndedMetric ends a session crashed (agent dies) and one stuck
// (agent never closes) and checks jobshop_sessions_ended_total labels (#71).
func TestSessionsEndedMetric(t *testing.T) {
	for _, tc := range []struct{ marker, resolution string }{
		{"crash", "crashed"},
		{"noclose", "stuck"},
	} {
		t.Run(tc.resolution, func(t *testing.T) {
			// In-process hosts: the agent still exits as a process (#467).
			root, start := startMetrics(t, control.Options{})
			writeMarker(t, root, tc.marker)
			admin, url := start()

			for _, title := range []string{"a", "b", "c"} {
				createTicket(t, admin, rpc.CreateParams{Title: title, Pool: "dev"})
			}
			want := `jobshop_sessions_ended_total{jobshop_pool="dev",jobshop_resolution="` + tc.resolution + `"`
			passEventually(t, root.Dir, func() bool {
				return strings.Contains(scrapeMetrics(t, url), want)
			}, want)
		})
	}
}

// TestTraces checks that the agent's close request is a server span in the
// session's trace, parented by the traceparent the agent got in its env.
func TestTraces(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	root, start := poolRootOpt(t, "1m", control.Options{Tracer: tp.Tracer("test")})
	defer start()()

	admin := dial(t, root.AdminSocket())
	createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})

	find := func(name string) (tracetest.SpanStub, bool) {
		for _, s := range exp.GetSpans() {
			if s.Name == name {
				return s, true
			}
		}
		return tracetest.SpanStub{}, false
	}
	var closeSpan tracetest.SpanStub
	passEventually(t, root.Dir, func() bool {
		s, ok := find("rpc " + rpc.MethodTicketClose)
		closeSpan = s
		return ok
	}, "close span")

	root2, ok := find("session")
	require.True(t, ok, "session root span")
	assert.Equal(t, root2.SpanContext.TraceID(), closeSpan.SpanContext.TraceID(), "close joins the session trace")
	assert.Equal(t, root2.SpanContext.SpanID(), closeSpan.Parent.SpanID(), "parent is the session span")
	assert.True(t, closeSpan.Parent.IsRemote())
	attrs := map[attribute.Key]string{}
	for _, kv := range closeSpan.Attributes {
		attrs[kv.Key] = kv.Value.String()
	}
	assert.Equal(t, rpc.MethodTicketClose, attrs[telemetry.AttrMethod])
	assert.Equal(t, "dev", attrs[telemetry.AttrPool])
	assert.NotEmpty(t, attrs[telemetry.AttrSession])

	spawn, ok := find("session spawn")
	require.True(t, ok, "spawn lifecycle span")
	assert.Equal(t, root2.SpanContext.TraceID(), spawn.SpanContext.TraceID())
	_, ok = find("supervisor tick")
	assert.True(t, ok, "tick span")
}

// TestCancelDuringStartup cancels after the admin socket is up but before
// open sessions are listed: Run must return nil and clean up (#61).
func TestCancelDuringStartup(t *testing.T) {
	root, _ := poolRoot(t, "1m")
	appendConfig(t, root, "telemetry:\n  metrics_listen: 127.0.0.1:0\n")

	ctx, cancel := context.WithCancel(t.Context())
	err := control.Run(ctx, root, control.Options{
		Tick: 50 * time.Millisecond, HostExe: os.Args[0],
		MetricsReady: func(string) { cancel() },
	})
	require.NoError(t, err)
	assert.NoFileExists(t, root.AdminSocket())
}
