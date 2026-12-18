package control

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// subscribePoll is the fallback when a journal directory cannot be watched yet.
const subscribePoll = 200 * time.Millisecond

// sessionSubscribe streams a session's journal as session.event
// notifications on the caller's connection, from SinceSeq until the
// session closes or the caller goes away. State events carry no seq, so
// a client resumes from the last seq it saw without gaps or repeats.
func (c *Controller) sessionSubscribe(ctx context.Context, sc scope, p rpc.SessionSubscribeParams) (any, error) {
	if err := requireAdmin(sc, "session subscribe"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	var changes <-chan rpc.Event
	var lagged <-chan struct{}
	if c.events != nil {
		var stop func()
		changes, lagged, stop = c.events.Watch()
		defer stop()
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.sees(t.Project) {
		return nil, sc.notIn(t.Project)
	}
	if t.Kind != domain.KindSession {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	if sc.peer == nil || sc.peer.conn == nil {
		return nil, fmt.Errorf("%w: subscribe needs a socket connection", domain.ErrInvalid)
	}
	defer c.super.watch(p.ID)()
	// Events reach Desk, chat gateways and A2A peers (#574): redact with
	// the session's env and the configured rules, built once per subscription.
	red := c.redactor(sessionEnv(c.root.SessionDir(p.ID)))
	send := func(ev rpc.SessionEvent) error {
		if p.Gateway != "" {
			b := c.resolveSubscriberBinding(ctx, p.ID, p.Gateway, p.Channel)
			filtered, keep := conversation.FilterGatewayEvent(b, ev)
			if !keep {
				return nil
			}
			ev = filtered
		}
		ev.Session = p.ID
		redactEvent(red, &ev)
		return sc.peer.conn.SendNotification(ctx, rpc.NotifySessionEvent, ev)
	}
	sub := sessionSubscription{
		dir: c.root.SessionDir(p.ID), clock: c.clk(), changes: changes, lagged: lagged,
		get: c.store.Get, redact: red.Text, send: send,
		notes: func(ctx context.Context) []rpc.SessionEvent {
			return c.passiveNoteEvents(ctx, p.ID, t.Pool)
		},
	}
	res, err := sub.run(ctx, t, p)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// resolveSubscriberBinding loads the active RoomBinding for a gateway stream
// subscriber so live direction, relay_humans, and echo suppression apply.
func (c *Controller) resolveSubscriberBinding(ctx context.Context, sessionID, gateway, channel string) domain.RoomBinding {
	if channel != "" {
		if b, err := conversation.GetBinding(ctx, c.store, gateway, channel); err == nil && b.Session == sessionID {
			return b
		}
		return domain.RoomBinding{Gateway: gateway, Channel: channel, Session: sessionID, Direction: domain.BindingBidirectional}
	}
	if list, err := conversation.ListBindings(ctx, c.store, sessionID, gateway, "", ""); err == nil && len(list) == 1 {
		return list[0]
	}
	return domain.RoomBinding{Gateway: gateway, Session: sessionID, Direction: domain.BindingBidirectional}
}

// redactEvent masks secrets in the text fields of a session event.
func redactEvent(red *redact.Redactor, ev *rpc.SessionEvent) {
	ev.Text = red.Text(ev.Text)
	ev.Context = red.Text(ev.Context)
	ev.Error = red.Text(ev.Error)
	if ev.Tool != nil {
		ev.Tool.Title = red.Text(ev.Tool.Title)
		ev.Tool.Target = red.Text(ev.Tool.Target)
		ev.Tool.Intent = red.Text(ev.Tool.Intent)
	}
}

// sessionSubscription follows one session. Subscribe to ticket changes before
// reading the initial ticket so a concurrent close cannot be missed.
type sessionSubscription struct {
	dir     string
	clock   clock.Clock
	changes <-chan rpc.Event
	lagged  <-chan struct{}
	get     func(context.Context, string) (domain.Ticket, error)
	redact  func(string) string
	send    func(rpc.SessionEvent) error
	notes   func(context.Context) []rpc.SessionEvent
}

// run replays journal events after the cursor and follows appends until
// the ticket closes or the caller disconnects. State events carry no seq.
func (sub sessionSubscription) run(ctx context.Context, t domain.Ticket, p rpc.SessionSubscribeParams) (rpc.SessionSubscribeResult, error) {
	if p.SinceSeq == 0 && p.Tail > 0 {
		// Seq is 1-based and gapless, so the last Tail frames follow
		// last-Tail (#614).
		if last, _ := host.JournalTail(sub.dir); last > 0 {
			p.SinceSeq = max(last-p.Tail, 0)
		}
	}
	state := func(t domain.Ticket) error {
		return sub.send(rpc.SessionEvent{Type: rpc.EventState, Status: t.Status, Resolution: t.Resolution, First: p.SinceSeq + 1})
	}
	if err := state(t); err != nil {
		return rpc.SessionSubscribeResult{}, err
	}
	path := filepath.Join(sub.dir, host.JournalFile)
	var watcher *fsnotify.Watcher
	var writes <-chan fsnotify.Event
	var watchErrors <-chan error
	defer func() {
		if watcher != nil {
			_ = watcher.Close()
		}
	}()
	ev := rpc.EventDecoder{Redact: sub.redact}
	var off int64
	seenNotes := map[string]bool{}
	res := rpc.SessionSubscribeResult{Seq: p.SinceSeq}
	last := t
	for {
		if watcher == nil {
			// Register before reading, so an append cannot fall in a watch gap.
			w, err := fsnotify.NewWatcher()
			if err == nil {
				if err = w.Add(filepath.Dir(path)); err == nil {
					watcher, writes, watchErrors = w, w.Events, w.Errors
				} else {
					_ = w.Close()
				}
			}
		}
		frames, next, err := host.ReadFrom(path, off)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return rpc.SessionSubscribeResult{}, err
		}
		off = next
		for _, fr := range frames {
			// Tool titles come from earlier frames, so all are decoded;
			// only those after SinceSeq are sent.
			out, ok := ev.Decode(fr.Seq, fr.T, fr.From, fr.Msg)
			if !ok || fr.Seq <= p.SinceSeq {
				continue
			}
			if err := sub.send(out); err != nil {
				return rpc.SessionSubscribeResult{}, err
			}
			res.Seq = fr.Seq
		}
		if sub.notes != nil {
			for _, note := range sub.notes(ctx) {
				if len(note.Messages) == 0 || seenNotes[note.Messages[0].ID] {
					continue
				}
				seenNotes[note.Messages[0].ID] = true
				if err := sub.send(note); err != nil {
					return rpc.SessionSubscribeResult{}, err
				}
			}
		}
		if last.Status == domain.StatusClosed {
			// Frames read after the close was seen are the last ones.
			res.Closed, res.Resolution = true, last.Resolution
			return res, nil
		}
		var fallback <-chan time.Time
		if watcher == nil || sub.changes == nil {
			fallback = sub.clock.After(subscribePoll)
		}
	awaitChange:
		for {
			select {
			case <-ctx.Done():
				return res, nil
			case <-fallback:
				break awaitChange
			case ev, ok := <-writes:
				if !ok || (ev.Name == filepath.Dir(path) && ev.Has(fsnotify.Remove|fsnotify.Rename)) {
					return rpc.SessionSubscribeResult{}, fmt.Errorf("session journal watch ended; reconnect to resume")
				}
				if ev.Name == path {
					break awaitChange
				}
			case err, ok := <-watchErrors:
				if !ok {
					return rpc.SessionSubscribeResult{}, fmt.Errorf("session journal watch closed; reconnect to resume")
				}
				return rpc.SessionSubscribeResult{}, fmt.Errorf("watch session journal: %w", err)
			case ev := <-sub.changes:
				if ev.ID == p.ID || (ev.TicketKind == domain.KindMessage && ev.Op == "create") {
					break awaitChange
				}
			case <-sub.lagged:
				return rpc.SessionSubscribeResult{}, fmt.Errorf("session state subscription lagged; reconnect to resume")
			}
		}
		t, err := sub.get(ctx, p.ID)
		if err != nil {
			if ctx.Err() != nil {
				return res, nil
			}
			return rpc.SessionSubscribeResult{}, err
		}
		if t.Status != last.Status || t.Resolution != last.Resolution {
			if err := state(t); err != nil {
				return rpc.SessionSubscribeResult{}, err
			}
		}
		last = t
	}
}
