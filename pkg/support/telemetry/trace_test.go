package telemetry

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestTracingCustomPathAndHeaders(t *testing.T) {
	var mu sync.Mutex
	got := map[string]string{} // path -> Authorization
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got[r.URL.Path] = r.Header.Get("Authorization")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx := context.Background()
	tr, err := NewTracing(ctx, Export{
		TracesURL: srv.URL + "/insert/opentelemetry/v1/traces",
		Headers:   map[string]string{"Authorization": "Bearer tok"},
	})
	require.NoError(t, err)
	_, span := tr.Tracer().Start(ctx, "test span")
	span.End()
	require.NoError(t, tr.Shutdown(ctx))

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, map[string]string{"/insert/opentelemetry/v1/traces": "Bearer tok"}, got)
}

func TestStartExportsLogs(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx := context.Background()
	var stderr strings.Builder
	p, err := Start(ctx, "desk", Export{LogsURL: srv.URL + "/v1/logs"}, slog.NewTextHandler(&stderr, nil))
	require.NoError(t, err)
	p.Log.Info("hello")
	require.NoError(t, p.Shutdown(ctx))

	assert.Contains(t, stderr.String(), "process=desk")
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"/v1/logs"}, paths)
}

// TestHTTPClientHidesURL (JOB-105): a call is a client span with the host
// and the route template, and nothing of the real path or query, where a
// webhook URL or token may sit. The request on the wire is unchanged.
func TestHTTPClientHidesURL(t *testing.T) {
	t.Parallel()
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got.Store(r.URL.RequestURI())
		_, _ = io.Copy(io.Discard, r.Body)
	}))
	t.Cleanup(srv.Close)

	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	t.Cleanup(func() { _ = tp.Shutdown(context.WithoutCancel(t.Context())) })
	m, err := NewMetrics()
	require.NoError(t, err)

	ctx, root := tp.Tracer("t").Start(WithMetrics(t.Context(), m), "root")
	ctx = WithRoute(ctx, "/hook/{id}")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/hook/SECRET-TOKEN?key=SECRET-QUERY", strings.NewReader("x"))
	require.NoError(t, err)
	resp, err := HTTPClient("hook", time.Minute).Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())
	root.End()

	assert.Equal(t, "/hook/SECRET-TOKEN?key=SECRET-QUERY", got.Load(), "the real URL goes on the wire")
	var client tracetest.SpanStub
	for _, s := range exp.GetSpans() {
		if strings.HasPrefix(s.Name, "HTTP ") {
			client = s
		}
	}
	require.NotEmpty(t, client.Name)
	assert.Equal(t, "HTTP POST "+strings.TrimPrefix(srv.URL, "http://")+"/hook/{id}", client.Name)
	assert.Equal(t, root.SpanContext().SpanID(), client.Parent.SpanID())
	for _, kv := range client.Attributes {
		v := kv.Value.String()
		assert.NotContains(t, v, "SECRET", string(kv.Key))
	}
}

// TestRecordSlow: only work past the threshold, under a recording span,
// becomes a span.
func TestRecordSlow(t *testing.T) {
	t.Parallel()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	ctx, root := tp.Tracer("t").Start(t.Context(), "root")

	RecordSlow(ctx, "fast", time.Now(), time.Hour, nil)
	RecordSlow(ctx, "slow", time.Now().Add(-time.Second), time.Millisecond, nil)
	RecordSlow(context.Background(), "orphan", time.Now().Add(-time.Second), time.Millisecond, nil)
	root.End()

	var names []string
	for _, s := range exp.GetSpans() {
		names = append(names, s.Name)
	}
	assert.ElementsMatch(t, []string{"slow", "root"}, names)
}

// TestResourceOnAllSignals checks traces, logs and metrics carry one
// resource (JOB-106). OTLP/HTTP bodies are uncompressed protobuf, so
// attribute keys and values appear in them as plain bytes.
func TestResourceOnAllSignals(t *testing.T) {
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "")
	t.Setenv("OTEL_SERVICE_NAME", "")
	var mu sync.Mutex
	bodies := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies[r.URL.Path] += string(b)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx := context.Background()
	res, err := NewResource(ctx, Identity{
		Instance: "selfdev", Root: "/var/lib/jobshop", Version: "0.6.18", Commit: "abc123",
		Attributes: map[string]string{"deployment.environment": "prod"},
	})
	require.NoError(t, err)
	p, err := Start(ctx, "serve", Export{TracesURL: srv.URL + "/v1/traces", LogsURL: srv.URL + "/v1/logs", Resource: res},
		slog.DiscardHandler)
	require.NoError(t, err)
	_, span := p.Tracer.Start(ctx, "test span")
	span.End()
	p.Log.Info("hello")
	require.NoError(t, p.Shutdown(ctx))

	want := []string{
		"service.name", "jobshop", "service.version", "0.6.18+abc123", "jobshop.instance",
		"service.instance.id", "selfdev", "jobshop.commit", "abc123", "deployment.environment", "prod",
	}
	mu.Lock()
	for _, path := range []string{"/v1/traces", "/v1/logs"} {
		for _, w := range want {
			assert.Contains(t, bodies[path], w, path)
		}
	}
	mu.Unlock()

	m, err := NewMetricsFor(p.Resource)
	require.NoError(t, err)
	defer func() { _ = m.Shutdown(ctx) }()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	var info string
	for l := range strings.SplitSeq(rec.Body.String(), "\n") {
		if strings.HasPrefix(l, "target_info{") {
			info = l
		}
	}
	for _, w := range []string{
		`service_name="jobshop"`, `service_version="0.6.18+abc123"`, `jobshop_instance="selfdev"`,
		`service_instance_id="selfdev"`, `deployment_environment="prod"`,
	} {
		assert.Contains(t, info, w)
	}
}

// TestResourceEnvWins pins the precedence: OTEL_SERVICE_NAME and
// OTEL_RESOURCE_ATTRIBUTES override the config, which overrides the
// defaults.
func TestResourceEnvWins(t *testing.T) {
	t.Setenv("OTEL_SERVICE_NAME", "jobshop-canary")
	t.Setenv("OTEL_RESOURCE_ATTRIBUTES", "jobshop.instance=from-env,deployment.environment=staging")
	res, err := NewResource(context.Background(), Identity{
		Instance: "selfdev", Version: "v1",
		Attributes: map[string]string{"deployment.environment": "prod", "team": "a"},
	})
	require.NoError(t, err)
	got := map[attribute.Key]string{}
	for _, kv := range res.Attributes() {
		got[kv.Key] = kv.Value.String()
	}
	assert.Equal(t, "jobshop-canary", got["service.name"])
	assert.Equal(t, "from-env", got["jobshop.instance"])
	assert.Equal(t, "selfdev", got["service.instance.id"], "env did not set it")
	assert.Equal(t, "staging", got["deployment.environment"])
	assert.Equal(t, "a", got["team"])
	assert.Equal(t, "v1", got["service.version"])
}

func TestDefaultInstance(t *testing.T) {
	assert.Equal(t, "selfdev", DefaultInstance("/srv/selfdev"))
	got := DefaultInstance("/var/lib/jobshop")
	assert.True(t, strings.HasSuffix(got, ":/var/lib/jobshop"), got)
	assert.NotEqual(t, ":/var/lib/jobshop", got)
}

func TestServiceVersion(t *testing.T) {
	assert.Equal(t, "0.6.18+abc", serviceVersion("0.6.18+abc", "abc"), "nix build already has it")
	assert.Equal(t, "dev+abc", serviceVersion("dev", "abc"))
	assert.Equal(t, "dev", serviceVersion("dev", "unknown"))
}
