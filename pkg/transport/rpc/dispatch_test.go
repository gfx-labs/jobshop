package rpc

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// TestDispatchNamesCaller (#1529): the context a method runs with names the
// method, so the store can count its reads under it.
func TestDispatchNamesCaller(t *testing.T) {
	t.Parallel()
	metrics, err := telemetry.NewMetrics()
	require.NoError(t, err)
	var got string
	d := Dispatcher[struct{}, struct{}]{
		Methods: map[string]Method[struct{}, struct{}]{
			"ticket.list": {Call: func(_ struct{}, ctx context.Context, _ struct{}, _ json.RawMessage) (any, error) {
				got = store.CallerOf(ctx)
				return nil, nil
			}},
		},
		Authorize: func(*struct{}, string, string) (Whoami, error) { return Whoami{}, nil },
		Metrics:   metrics,
		Tracer:    noop.NewTracerProvider().Tracer("test"),
		Log:       slog.New(slog.DiscardHandler),
	}
	_, rerr := d.Handler(t.Context(), struct{}{}, struct{}{})(t.Context(), "ticket.list", nil)
	require.Nil(t, rerr)
	require.Equal(t, "rpc ticket.list", got)
}
