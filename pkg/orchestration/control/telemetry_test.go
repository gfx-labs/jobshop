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

// metricsRoot returns a fake-agent pool root with /metrics listening on a free port.
func metricsRoot(t *testing.T) config.Root {
	t.Helper()
	return newConfig().fakePool("dev", "").with("telemetry:\n  metrics_listen: 127.0.0.1:0").root(t)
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
	t.Parallel()
	c := startPool(t, metricsRoot(t))
	url := c.MetricsURL()
	createTicket(t, c.Admin, rpc.CreateParams{Title: "t", Pool: "dev"})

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
	c.PassEventually(func() bool {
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
	t.Parallel()
	for _, tc := range []struct{ marker, resolution string }{
		{"crash", "crashed"},
		{"noclose", "stuck"},
	} {
		t.Run(tc.resolution, func(t *testing.T) {
			t.Parallel()
			// In-process hosts: the agent still exits as a process (#467).
			root := metricsRoot(t)
			writeMarker(t, root, tc.marker)
			c := startPool(t, root)
			url := c.MetricsURL()

			for _, title := range []string{"a", "b", "c"} {
				createTicket(t, c.Admin, rpc.CreateParams{Title: title, Pool: "dev"})
			}
			want := `jobshop_sessions_ended_total{jobshop_pool="dev",jobshop_resolution="` + tc.resolution + `"`
			c.PassEventually(func() bool {
				return strings.Contains(scrapeMetrics(t, url), want)
			}, want)
		})
	}
}

// TestTraces checks that the agent's close request is a server span in the
// session's trace, parented by the traceparent the agent got in its env.
func TestTraces(t *testing.T) {
	t.Parallel()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	c := startPool(t, newConfig().fakePool("dev", "").root(t), control.Options{Tracer: tp.Tracer("test")})

	createTicket(t, c.Admin, rpc.CreateParams{Title: "t", Pool: "dev"})

	find := func(name string) (tracetest.SpanStub, bool) {
		for _, s := range exp.GetSpans() {
			if s.Name == name {
				return s, true
			}
		}
		return tracetest.SpanStub{}, false
	}
	var closeSpan tracetest.SpanStub
	c.PassEventually(func() bool {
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
	t.Parallel()
	root := metricsRoot(t)

	ctx, cancel := context.WithCancel(t.Context())
	err := control.Run(ctx, root, control.Options{
		Tick: 50 * time.Millisecond, HostExe: os.Args[0],
		MetricsReady: func(string) { cancel() },
	})
	require.NoError(t, err)
	assert.NoFileExists(t, root.AdminSocket())
}
