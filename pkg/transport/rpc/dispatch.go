package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Method is a typed handler bound to its wire decoder. Params is checked
// against the client schema in Specs (#542).
type Method[C, S any] struct {
	Call   func(C, context.Context, S, json.RawMessage) (any, error)
	Params reflect.Type
}

// Bind decodes a request into P without rounding numbers in dynamic fields.
func Bind[C, S, P any](fn func(C, context.Context, S, P) (any, error)) Method[C, S] {
	return Method[C, S]{Params: reflect.TypeFor[P](), Call: func(c C, ctx context.Context, sc S, raw json.RawMessage) (any, error) {
		var p P
		if len(raw) > 0 && string(raw) != "null" {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			dec.DisallowUnknownFields()
			if err := dec.Decode(&p); err != nil {
				return nil, acp.NewInvalidParams(err.Error())
			}
		}
		return fn(c, ctx, sc, p)
	}}
}

// Dispatcher serves a method table on a socket. The owner authorizes each
// call against a private copy of the socket scope and returns its identity
// for tracing. An actor override must never reach the next request.
type Dispatcher[C, S any] struct {
	Methods   map[string]Method[C, S]
	Authorize func(scope *S, method, actor string) (Whoami, error)
	Metrics   *telemetry.Metrics
	Tracer    trace.Tracer
	Log       *slog.Logger
}

// Handler joins the request and socket lifetimes, so closing either
// cancels in-flight calls.
func (d Dispatcher[C, S]) Handler(sockCtx context.Context, c C, sockScope S) acp.MethodHandler {
	return func(reqCtx context.Context, name string, params json.RawMessage) (any, *acp.RequestError) {
		sc := sockScope
		ctx, cancel := context.WithCancel(reqCtx)
		defer cancel()
		stop := context.AfterFunc(sockCtx, cancel)
		defer stop()
		h, ok := d.Methods[name]
		if !ok {
			return nil, acp.NewMethodNotFound(name)
		}
		params, meta := SplitMeta(params)
		who, err := d.Authorize(&sc, name, meta.Actor)
		if err != nil {
			return nil, ToWire(err)
		}
		ctx = telemetry.WithTraceParent(telemetry.WithMetrics(ctx, d.Metrics), meta.TraceParent)
		// Names the caller of the reads below it in the slow-tick record (#1529).
		ctx = store.WithCaller(ctx, "rpc "+name)
		ctx, span := d.Tracer.Start(ctx, "rpc "+name, trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(telemetry.AttrMethod.String(name), attribute.String("jobshop.actor", who.Actor)))
		defer span.End()
		if who.Session != "" {
			span.SetAttributes(telemetry.AttrSession.String(who.Session), telemetry.AttrPool.String(who.Pool),
				telemetry.AttrProject.String(who.Project))
		}
		defer d.Metrics.Since(ctx, time.Now(), name)
		res, err := h.Call(c, ctx, sc, params)
		if err != nil {
			if !errors.Is(err, domain.ErrNoWork) {
				span.SetStatus(otelcodes.Error, err.Error())
				d.Log.DebugContext(ctx, "rpc error", "method", name, "actor", who.Actor, "err", err)
			}
			return nil, ToWire(err)
		}
		return res, nil
	}
}
