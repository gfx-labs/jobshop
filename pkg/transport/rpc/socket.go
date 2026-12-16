package rpc

import (
	"context"
	"time"
)

// Caller is the client interface to the controller admin API shared by
// Desk and the A2A gateway.
type Caller interface {
	Call(ctx context.Context, method string, params, out any) error
	Events(ctx context.Context, p EventsSubscribeParams, fn func(Event)) (EventsSubscribeResult, error)
	Subscribe(ctx context.Context, p SessionSubscribeParams, fn func(SessionEvent)) (SessionSubscribeResult, error)
}

// Call invokes method on c and decodes the result into a new T.
func Call[T any](ctx context.Context, c Caller, method string, params any) (T, error) {
	var out T
	return out, c.Call(ctx, method, params, &out)
}

// Socket is a Caller that dials the admin socket per call, so a
// controller restart costs one failed request, not a dead client.
type Socket struct{ Path string }

// Call implements Caller.
func (s Socket) Call(ctx context.Context, method string, p, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	c, err := Dial(ctx, s.Path)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	return c.Call(ctx, method, p, out)
}

// Events implements Caller.
func (s Socket) Events(ctx context.Context, p EventsSubscribeParams, fn func(Event)) (EventsSubscribeResult, error) {
	c, err := Dial(ctx, s.Path)
	if err != nil {
		return EventsSubscribeResult{Seq: p.SinceSeq}, err
	}
	defer func() { _ = c.Close() }()
	return c.Events(ctx, p, fn)
}

// Subscribe implements Caller.
func (s Socket) Subscribe(ctx context.Context, p SessionSubscribeParams, fn func(SessionEvent)) (SessionSubscribeResult, error) {
	c, err := Dial(ctx, s.Path)
	if err != nil {
		return SessionSubscribeResult{Seq: p.SinceSeq}, err
	}
	defer func() { _ = c.Close() }()
	return c.Subscribe(ctx, p, fn)
}
