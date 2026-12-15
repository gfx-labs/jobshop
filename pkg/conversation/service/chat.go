package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/stream"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// SessionSend delivers text to a session as a message ticket, so queueing
// and interrupts are the #16 delivery. By pool and key it starts the
// session when a chat pool has none open for the key.
func (c *Service) SessionSend(ctx context.Context, sc rpc.Whoami, p rpc.SessionSendParams) (any, error) {
	if err := requireAdmin(sc, "session send"); err != nil {
		return nil, err
	}
	probe, err := conversation.CheckSend(p)
	if err != nil {
		return nil, err
	}
	var sess domain.Ticket
	pool := p.Pool
	if p.ID != "" {
		if sess, err = c.OpenSessionTicket(ctx, p.ID); err != nil {
			return nil, err
		}
		pool = sess.Pool
	}
	// Check before keyedSession, so a refused send starts no session.
	if p.Interrupt {
		if err := c.CheckInterrupt(ctx, "pool:"+pool); err != nil {
			return nil, err
		}
	}
	if p.Attach {
		if pl, ok := c.Config().Pools[pool]; !ok || pl.Attach != config.AttachRW {
			return nil, fmt.Errorf("%w: pool %q of session %s does not allow rw attach (set attach: rw)", domain.ErrInvalid, pool, sess.ID)
		}
	}
	var started bool
	if p.ID == "" {
		if sess, started, err = c.keyedSession(ctx, c.Config(), sc, pool, p.Key); err != nil {
			return nil, err
		}
	}
	if probe {
		return rpc.SessionSendResult{Session: sess.ID}, nil
	}
	// A human writing lifts the read-only first turn (#606).
	c.humanWrote(ctx, sess.ID)
	c.noteOperator(ctx, sess, sc.Actor)
	c.resumeSession(ctx, sess.ID)
	id, err := c.Store.NewID(sess.Project)
	if err != nil {
		return nil, err
	}
	attachments, err := c.saveAttachments(sc, sess.ID, id, p.Attachments)
	if err != nil {
		return nil, err
	}
	m, err := c.queueMessage(ctx, sess, id, p.Text, domain.MessageFields{
		From: sc.Actor, Interrupt: p.Interrupt, Context: p.Context, Attachments: attachments,
	})
	if err != nil {
		if len(attachments) > 0 {
			conversation.RemoveAttachments(c.AttachmentDir(sess.ID), id)
		}
		return nil, err
	}
	return rpc.SessionSendResult{Session: sess.ID, Message: m, Started: started}, nil
}

// Controller prompts must not lift read-only or change the chat's operator.
func (c *Service) sendMessage(ctx context.Context, sess domain.Ticket, text, msgContext string) error {
	_, err := c.queueMessage(ctx, sess, "", text, domain.MessageFields{From: "controller", Context: msgContext})
	return err
}

func (c *Service) queueMessage(ctx context.Context, sess domain.Ticket, id, text string, f domain.MessageFields) (domain.Ticket, error) {
	draft, err := conversation.Message(sess, id, text, f)
	if err != nil {
		return domain.Ticket{}, err
	}
	m, err := store.Create(ctx, c.Store, f.From, draft)
	if err == nil {
		c.Sessions.Wake(sess.ID)
	}
	return m, err
}

// OpenSessionTicket rejects closed sessions and tickets of other kinds.
func (c *Service) OpenSessionTicket(ctx context.Context, id string) (domain.Ticket, error) {
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return t, err
	}
	if t.Kind != domain.KindSession {
		return t, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, id, t.Kind)
	}
	if t.Status == domain.StatusClosed {
		return t, fmt.Errorf("%w: session %s", domain.ErrClosed, id)
	}
	return t, nil
}

// keyedSession finds the open session for key in pool, or starts one when
// pool is a chat pool. Ticket pools get sessions from the supervisor only.
func (c *Service) keyedSession(ctx context.Context, cfg *config.Config, sc rpc.Whoami, pool, key string) (domain.Ticket, bool, error) {
	if sess, start, err := conversation.RouteKeyed(ctx, c.Store, cfg, pool, key); err != nil || !start {
		return sess, false, err
	}
	if err := c.HumanSlot(ctx, cfg, pool); err != nil {
		return domain.Ticket{}, false, err
	}
	t, err := c.Sessions.Start(ctx, cfg, sc.Actor, pool, key)
	if errors.Is(err, domain.ErrAlreadyExist) {
		// A concurrent send created it; the key index allows one open.
		if t, ok, ferr := conversation.OpenKeyed(ctx, c.Store, key); ferr == nil && ok && t.Pool == pool {
			return t, false, nil
		}
	}
	if err != nil {
		return domain.Ticket{}, false, err
	}
	return t, true, nil
}

// SessionSubscribe streams a session's journal as session.event
// notifications on the caller's connection, from SinceSeq until the
// session closes or the caller goes away. State events carry no seq, so
// a client resumes from the last seq it saw without gaps or repeats.
func (c *Service) SessionSubscribe(ctx context.Context, sc rpc.Whoami, p rpc.SessionSubscribeParams, notify func(rpc.SessionEvent) error) (any, error) {
	if err := requireAdmin(sc, "session subscribe"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	var changes <-chan rpc.Event
	var lagged <-chan struct{}
	if c.Stream.Watch != nil {
		var stop func()
		changes, lagged, stop = c.Stream.Watch()
		defer stop()
	}
	t, err := c.Store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindSession {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	if notify == nil {
		return nil, fmt.Errorf("%w: subscribe needs a socket connection", domain.ErrInvalid)
	}
	defer c.Sessions.Watch(p.ID)()
	// Events reach Desk, chat gateways and A2A peers (#574): redact with
	// the session's env and the configured rules, built once per subscription.
	red := c.Stream.Redactor(p.ID)
	send := func(ev rpc.SessionEvent) error {
		ev.Session = p.ID
		RedactEvent(red, &ev)
		return notify(ev)
	}
	sub := stream.Subscription{
		Dir: c.Root.SessionDir(p.ID), Clock: c.Stream.Clock(), Changes: changes, Lagged: lagged,
		Get: c.Store.Get, Redact: red.Text, Send: send,
	}
	res, err := sub.Run(ctx, t, p)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// RedactEvent masks secrets in the text fields of a session event.
func RedactEvent(red *redact.Redactor, ev *rpc.SessionEvent) {
	ev.Text = red.Text(ev.Text)
	ev.Context = red.Text(ev.Context)
	ev.Error = red.Text(ev.Error)
	if ev.Tool != nil {
		ev.Tool.Title = red.Text(ev.Tool.Title)
		ev.Tool.Target = red.Text(ev.Tool.Target)
		ev.Tool.Intent = red.Text(ev.Tool.Intent)
	}
}

// HumanSlot checks that a human-initiated session (a chat send by key, a
// manual session.new in a pool) may start in pool. The supervisor fills a
// pool up to max_sessions; humans get one slot over that, so queued work
// never blocks a human from reaching a session (#190). Pools with
// max_sessions 0 are manual-only and stay uncapped.
func (c *Service) HumanSlot(ctx context.Context, cfg *config.Config, pool string) error {
	p, ok := cfg.Pools[pool]
	if !ok || p.MaxSessions == 0 {
		return nil
	}
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
	if err != nil {
		return err
	}
	// A suspended session has no host and takes no slot (JOB-189).
	if n := c.Sessions.Counted(open); n >= p.MaxSessions+1 {
		return fmt.Errorf("%w: pool %s has %d open sessions, max_sessions %d plus one reserved human slot", domain.ErrConflict, pool, n, p.MaxSessions)
	}
	return nil
}
