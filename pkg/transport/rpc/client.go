package rpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"unicode"
	"unicode/utf8"

	acp "github.com/coder/acp-go-sdk"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Error codes in the JSON-RPC server-defined range, one per store error.
const (
	CodeNotFound     = -32001
	CodeConflict     = -32002
	CodeNotHolder    = -32003
	CodeNoWork       = -32004
	CodeInvalid      = -32005
	CodeCycle        = -32006
	CodeClosed       = -32007
	CodeAlreadyExist = -32008
	CodeForbidden    = -32009
)

// ErrForbidden means the caller's scope does not allow the operation.
var ErrForbidden = errors.New("forbidden")

var codes = []struct {
	code int
	err  error
}{
	{CodeNotFound, domain.ErrNotFound},
	{CodeConflict, domain.ErrConflict},
	{CodeNotHolder, domain.ErrNotHolder},
	{CodeNoWork, domain.ErrNoWork},
	{CodeInvalid, domain.ErrInvalid},
	{CodeCycle, domain.ErrCycle},
	{CodeClosed, domain.ErrClosed},
	{CodeAlreadyExist, domain.ErrAlreadyExist},
	{CodeForbidden, ErrForbidden},
}

// ToWire maps an error to a JSON-RPC error that keeps its kind.
func ToWire(err error) *acp.RequestError {
	if err == nil {
		return nil
	}
	var re *acp.RequestError
	if errors.As(err, &re) {
		return re
	}
	for _, c := range codes {
		if errors.Is(err, c.err) {
			return &acp.RequestError{Code: c.code, Message: err.Error()}
		}
	}
	return &acp.RequestError{Code: -32603, Message: err.Error()}
}

// remoteError is a server error that still matches the store sentinel.
type remoteError struct {
	msg  string
	kind error
}

func (e *remoteError) Error() string { return e.msg }

func (e *remoteError) Unwrap() error { return e.kind }

// FromWire maps a JSON-RPC error back so callers can use errors.Is with
// store sentinels.
func FromWire(err error) error {
	var re *acp.RequestError
	if !errors.As(err, &re) {
		return err
	}
	for _, c := range codes {
		if re.Code == c.code {
			return &remoteError{msg: re.Message, kind: c.err}
		}
	}
	if re.Data != nil {
		return fmt.Errorf("%s: %v", re.Message, re.Data)
	}
	return errors.New(re.Message)
}

// Client is a connection to a controller or session socket.
type Client struct {
	nc       net.Conn
	conn     *acp.Connection
	onEvent  eventSlot[SessionEvent]
	onChange eventSlot[Event]
}

type eventSlot[E any] struct {
	fn atomic.Pointer[func(E)]
}

func (s *eventSlot[E]) dispatch(params json.RawMessage) (any, *acp.RequestError) {
	fn := s.fn.Load()
	if fn == nil {
		return nil, nil
	}
	var ev E
	if err := json.Unmarshal(params, &ev); err != nil {
		return nil, acp.NewInvalidParams(err.Error())
	}
	(*fn)(ev)
	return nil, nil
}

func streamCall[E, R any](ctx context.Context, c *Client, slot *eventSlot[E], method string, params any, since int64, seqOf func(E) int64, fn func(E)) (R, int64, error) {
	var seen atomic.Int64
	seen.Store(since)
	wrap := func(ev E) {
		if seq := seqOf(ev); seq > seen.Load() {
			seen.Store(seq)
		}
		fn(ev)
	}
	slot.fn.Store(&wrap)
	defer slot.fn.Store(nil)
	var res R
	err := c.Call(ctx, method, params, &res)
	return res, seen.Load(), err
}

// Dial connects to a unix socket.
func Dial(ctx context.Context, path string) (*Client, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("connect %s: %w (is the controller running?)", path, err)
	}
	// The controller only sends session.subscribe events back.
	gate := NewGate(nc)
	c := &Client{nc: nc}
	c.conn = acp.NewConnection(c.handle, nc, gate)
	c.conn.SetLogger(QuietLogger(slog.New(slog.DiscardHandler)))
	gate.Open()
	return c, nil
}

// Gate is a reader that blocks until Open. The SDK starts reading in
// NewConnection, and its receive loop reads the logger that SetLogger
// writes; holding reads until after SetLogger avoids that data race.
type Gate struct {
	r    io.Reader
	open chan struct{}
	once sync.Once
}

// NewGate wraps r closed.
func NewGate(r io.Reader) *Gate { return &Gate{r: r, open: make(chan struct{})} }

// Open lets reads through.
func (g *Gate) Open() { g.once.Do(func() { close(g.open) }) }

func (g *Gate) Read(p []byte) (int, error) {
	<-g.open
	return g.r.Read(p)
}

// QuietLogger returns l raised to WARN: the SDK logs every closed
// connection at INFO, which is one line per CLI call.
func QuietLogger(l *slog.Logger) *slog.Logger {
	return slog.New(minLevel{l.Handler(), slog.LevelWarn})
}

type minLevel struct {
	slog.Handler
	min slog.Level
}

func (h minLevel) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= h.min && h.Handler.Enabled(ctx, l)
}

func (h minLevel) WithAttrs(as []slog.Attr) slog.Handler {
	return minLevel{h.Handler.WithAttrs(as), h.min}
}

func (h minLevel) WithGroup(n string) slog.Handler { return minLevel{h.Handler.WithGroup(n), h.min} }

// Call invokes method and decodes the result into out (may be nil).
func (c *Client) Call(ctx context.Context, method string, params, out any) error {
	params, err := withMeta(ctx, params)
	if err != nil {
		return err
	}
	res, err := acp.SendRequest[json.RawMessage](c.conn, ctx, method, params)
	if err != nil {
		return FromWire(err)
	}
	if out == nil || len(res) == 0 {
		return nil
	}
	return json.Unmarshal(res, out)
}

// MetaKey carries request metadata (trace context) inside params, as ACP
// does with _meta.
const MetaKey = "_meta"

// Meta is request metadata.
type Meta struct {
	TraceParent string `json:"traceparent,omitempty"`
	// Actor names the person behind an admin-socket call, such as
	// "desk:alice" (#515). The controller honors it only on the admin
	// socket; a session socket's actor is fixed by the socket.
	Actor string `json:"actor,omitempty"`
}

type actorKey struct{}

// WithActor makes calls under ctx carry actor in _meta.actor.
func WithActor(ctx context.Context, actor string) context.Context {
	if actor == "" {
		return ctx
	}
	return context.WithValue(ctx, actorKey{}, actor)
}

// ActorFrom returns the actor set by WithActor.
func ActorFrom(ctx context.Context) string {
	a, _ := ctx.Value(actorKey{}).(string)
	return a
}

// MaxActor is the longest _meta.actor accepted, in bytes.
const MaxActor = 256

// ValidActor checks an actor name: at most MaxActor bytes of printable
// text, no control characters.
func ValidActor(a string) error {
	if a == "" || len(a) > MaxActor || !utf8.ValidString(a) {
		return fmt.Errorf("%w: actor must be 1 to %d bytes of UTF-8", domain.ErrInvalid, MaxActor)
	}
	for _, r := range a {
		if !unicode.IsPrint(r) {
			return fmt.Errorf("%w: actor has a non-printable character", domain.ErrInvalid)
		}
	}
	return nil
}

// withMeta adds _meta (traceparent, actor) from ctx to object params.
func withMeta(ctx context.Context, params any) (any, error) {
	tp := telemetry.TraceParent(ctx)
	actor := ActorFrom(ctx)
	if tp == "" && actor == "" {
		return params, nil
	}
	obj := map[string]json.RawMessage{}
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		if string(b) != "null" && json.Unmarshal(b, &obj) != nil {
			return params, nil // not an object: send without metadata
		}
	}
	m, err := json.Marshal(Meta{TraceParent: tp, Actor: actor})
	if err != nil {
		return nil, err
	}
	obj[MetaKey] = m
	return obj, nil
}

// SplitMeta removes _meta from object params.
func SplitMeta(raw json.RawMessage) (json.RawMessage, Meta) {
	var meta Meta
	if !bytes.Contains(raw, []byte(MetaKey)) {
		return raw, meta
	}
	obj := map[string]json.RawMessage{}
	if json.Unmarshal(raw, &obj) != nil {
		return raw, meta
	}
	m, ok := obj[MetaKey]
	if !ok {
		return raw, meta
	}
	_ = json.Unmarshal(m, &meta)
	delete(obj, MetaKey)
	out, err := json.Marshal(obj)
	if err != nil {
		return raw, meta
	}
	return out, meta
}

// Close closes the connection.
func (c *Client) Close() error {
	if err := c.nc.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

// Subscribe calls session.subscribe and passes each event to fn until the
// stream ends or ctx is done. fn runs on the connection's reader, in order.
// One subscription per client at a time. The result's Seq is the last seq
// seen even when ctx ends the call, so it can be passed to the next one.
func (c *Client) Subscribe(ctx context.Context, p SessionSubscribeParams, fn func(SessionEvent)) (SessionSubscribeResult, error) {
	res, seen, err := streamCall[SessionEvent, SessionSubscribeResult](ctx, c, &c.onEvent, MethodSessionSubscribe, p, p.SinceSeq, func(ev SessionEvent) int64 { return ev.Seq }, fn)
	res.Seq = max(res.Seq, seen)
	return res, err
}

// Events calls events.subscribe and passes each event to fn until the
// stream ends or ctx is done. fn runs on the connection's reader, in
// order. The result's Seq is the last seq seen.
func (c *Client) Events(ctx context.Context, p EventsSubscribeParams, fn func(Event)) (EventsSubscribeResult, error) {
	res, seen, err := streamCall[Event, EventsSubscribeResult](ctx, c, &c.onChange, MethodEventsSubscribe, p, p.SinceSeq, func(ev Event) int64 { return ev.Seq }, fn)
	res.Seq = max(res.Seq, seen)
	return res, err
}

// handle receives notifications from the controller.
func (c *Client) handle(_ context.Context, method string, params json.RawMessage) (any, *acp.RequestError) {
	switch method {
	case NotifyEvent:
		return c.onChange.dispatch(params)
	case NotifySessionEvent:
		return c.onEvent.dispatch(params)
	default:
		return nil, acp.NewMethodNotFound(method)
	}
}
