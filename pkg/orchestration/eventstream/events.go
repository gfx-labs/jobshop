// Package eventstream replays history and broadcasts committed changes.
package eventstream

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// events.subscribe (#147). Every store write records a history row with a
// global seq, so history is the change log: the store calls the hub after
// each commit, the hub's pump reads the new rows once, turns them into
// events and hands each subscriber a copy through a bounded channel. A
// full channel marks that subscriber lagged instead of waiting, so a slow
// client never holds up the pump or a write. Replay reads the same rows.

// DefaultEventBuffer is the per-subscriber event buffer.
const DefaultEventBuffer = 1024

type eventSub struct {
	ch     chan rpc.Event
	lagged chan struct{} // closed when the buffer overflowed
}

// Hub fans out changes without blocking on slow consumers.
type Hub struct {
	wake chan struct{} // cap 1; signaled after each commit
	size int

	mu   sync.Mutex
	last int64 // last seq published
	subs map[*eventSub]struct{}
}

// New allocates a hub with bounded subscriber queues.
func New(size int) *Hub {
	if size <= 0 {
		size = DefaultEventBuffer
	}
	return &Hub{wake: make(chan struct{}, 1), size: size, subs: map[*eventSub]struct{}{}}
}

// Kick is the store's OnCommit. It never blocks.
func (h *Hub) Kick() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

// add registers a subscriber and returns the last published seq: events
// after it arrive on the channel, earlier ones come from replay.
func (h *Hub) add() (*eventSub, int64) {
	s := &eventSub{ch: make(chan rpc.Event, h.size), lagged: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.subs[s] = struct{}{}
	return s, h.last
}

func (h *Hub) remove(s *eventSub) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.subs, s)
}

// Publish fans evs out. A subscriber whose buffer is full is dropped and
// told so through lagged.
func (h *Hub) Publish(evs []rpc.Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ev := range evs {
		h.last = max(h.last, ev.Seq)
		for s := range h.subs {
			select {
			case s.ch <- ev:
			default:
				delete(h.subs, s)
				close(s.lagged)
			}
		}
	}
}

// pumpEvents publishes new history rows until the controller stops.
type reader interface {
	Changes(context.Context, int64, int) (store.ChangePage, error)
	Get(context.Context, string) (domain.Ticket, error)
}

// Pump drains history after each commit until cancellation.
func (h *Hub) Pump(ctx context.Context, st reader, log *slog.Logger, note func(store.HistoryEntry, *domain.Ticket)) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.wake:
		}
		for ctx.Err() == nil {
			h.mu.Lock()
			after := h.last
			h.mu.Unlock()
			evs, err := readChanges(ctx, st, after, note)
			if err != nil {
				if ctx.Err() == nil {
					log.WarnContext(ctx, "events: read history", "err", err)
				}
				break
			}
			if len(evs) == 0 {
				// Learning and inbox writes can commit without ticket history.
				h.Publish([]rpc.Event{{Kind: rpc.EventKindState}})
				break
			}
			h.Publish(evs)
		}
	}
}

// readChanges reads one batch after seq. The pump also uses note to wake
// idle runners (JOB-197). Replay passes nil.
func readChanges(ctx context.Context, st reader, after int64, note func(store.HistoryEntry, *domain.Ticket)) ([]rpc.Event, error) {
	page, err := st.Changes(ctx, after, 0)
	if err != nil {
		return nil, err
	}
	tickets := map[string]*domain.Ticket{}
	out := make([]rpc.Event, 0, len(page.Changes))
	for _, r := range page.Changes {
		t, ok := tickets[r.TicketID]
		if !ok {
			if got, err := st.Get(ctx, r.TicketID); err == nil {
				t = &got
			}
			tickets[r.TicketID] = t
		}
		if note != nil {
			note(r, t)
		}
		out = append(out, toEvent(r, t))
	}
	return out, nil
}

// toEvent maps a history row. t is the ticket now, nil if it is gone.
func toEvent(h store.HistoryEntry, t *domain.Ticket) rpc.Event {
	ev := rpc.Event{
		Seq: h.Seq, Time: h.At, Kind: rpc.EventKindTicket, Op: h.Op,
		ID: h.TicketID, Revision: h.Revision, Actor: h.Actor,
	}
	var diff struct {
		Label      string          `json:"label"`
		Resolution string          `json:"resolution"`
		Fields     json.RawMessage `json:"fields"`
	}
	_ = json.Unmarshal(h.Diff, &diff)
	ev.Label = diff.Label
	if t == nil {
		return ev
	}
	ev.TicketKind, ev.Status, ev.Resolution, ev.Labels = t.Kind, t.Status, t.Resolution, t.Labels
	switch ev.TicketKind {
	case domain.KindSession:
		ev.Kind = rpc.EventKindSession
		switch h.Op {
		case "create":
			ev.Op = rpc.OpSessionStart
		case "close":
			ev.Op = rpc.OpSessionStop
			if diff.Resolution == "crashed" {
				ev.Op = rpc.OpSessionCrash
			}
		}
	case domain.KindRun:
		ev.Kind = rpc.EventKindRun
		if f, err := domain.DecodeFields[domain.RunFields](*t); err == nil {
			ev.State = f.State
		}
		if h.Op == "update" && len(diff.Fields) > 0 {
			var f domain.RunFields
			if json.Unmarshal(diff.Fields, &f) == nil && f.State != "" {
				ev.Op, ev.State = rpc.OpRunState, f.State
			}
		}
	}
	return ev
}

func eventMatches(p rpc.EventsSubscribeParams, ev rpc.Event) bool {
	if len(p.Kinds) > 0 && !slices.Contains(p.Kinds, ev.Kind) {
		return false
	}
	return len(p.Labels) == 0 || slices.ContainsFunc(p.Labels, func(l string) bool {
		return l == ev.Label || slices.Contains(ev.Labels, l)
	})
}

// Subscribe replays history up to registration, then streams live changes.
func (h *Hub) Subscribe(ctx context.Context, st reader, p rpc.EventsSubscribeParams, emit func(rpc.Event) error) (any, error) {
	sub, live := h.add()
	defer h.remove(sub)
	res := rpc.EventsSubscribeResult{Seq: p.SinceSeq}
	send := func(ev rpc.Event) error {
		// Filtered rows advance the resume mark too.
		prev := res.Seq
		if ev.Seq > 0 && ev.Kind != rpc.EventKindReady {
			res.Seq = max(res.Seq, ev.Seq)
		}
		switch ev.Kind {
		case rpc.EventKindReady, rpc.EventKindLagged: // always pass
		case rpc.EventKindActivity, rpc.EventKindPool, rpc.EventKindDesk, rpc.EventKindSystem, rpc.EventKindState:
			// Transient notifications have no ticket labels or history seq.
			if len(p.Kinds) > 0 && !slices.Contains(p.Kinds, ev.Kind) {
				return nil
			}
		default:
			if ev.Seq <= prev || !eventMatches(p, ev) {
				return nil
			}
		}
		return emit(ev)
	}
	// Replay rows up to what the hub had published when we registered;
	// later ones are already queued on sub.ch.
	if p.SinceSeq > 0 {
		for res.Seq < live {
			evs, err := readChanges(ctx, st, res.Seq, nil)
			if err != nil {
				return nil, err
			}
			if len(evs) == 0 {
				break
			}
			for _, ev := range evs {
				if ev.Seq > live {
					break
				}
				if err := send(ev); err != nil {
					return nil, err
				}
			}
			if evs[len(evs)-1].Seq >= live {
				break
			}
		}
	}
	res.Seq = max(res.Seq, live)
	if err := send(rpc.Event{Kind: rpc.EventKindReady, Seq: res.Seq}); err != nil {
		return nil, err
	}
	for {
		select {
		case <-ctx.Done():
			return res, nil
		case ev := <-sub.ch:
			if err := send(ev); err != nil {
				return nil, err
			}
		case <-sub.lagged:
			// Events still buffered were published before the overflow.
			for len(sub.ch) > 0 {
				if err := send(<-sub.ch); err != nil {
					return nil, err
				}
			}
			res.Lagged = true
			if err := send(rpc.Event{Kind: rpc.EventKindLagged, Seq: res.Seq}); err != nil {
				return nil, err
			}
			return res, nil
		}
	}
}

// Watch subscribes to live changes without replay.
func (h *Hub) Watch() (<-chan rpc.Event, <-chan struct{}, func()) {
	s, _ := h.add()
	return s.ch, s.lagged, func() { h.remove(s) }
}

// Wake receives coalesced commit notifications.
func (h *Hub) Wake() <-chan struct{} { return h.wake }

// StartAt seeds the replay boundary before the pump starts.
func (h *Hub) StartAt(seq int64) { h.last = seq }
