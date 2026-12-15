// Package stream follows a session journal and its ticket state. It is
// separate from conversation so Desk can use chat rules without acphost.
package stream

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/fsnotify/fsnotify"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// subscribePoll is the fallback when a journal directory cannot be watched yet.
const subscribePoll = 200 * time.Millisecond

// Subscription follows one session. Subscribe to ticket changes before
// reading the initial ticket so a concurrent close cannot be missed.
type Subscription struct {
	Dir     string
	Clock   clock.Clock
	Changes <-chan rpc.Event
	Lagged  <-chan struct{}
	Get     func(context.Context, string) (domain.Ticket, error)
	Redact  func(string) string
	Send    func(rpc.SessionEvent) error
}

// Run replays journal events after the cursor and follows appends until
// the ticket closes or the caller disconnects. State events carry no seq.
func (sub Subscription) Run(ctx context.Context, t domain.Ticket, p rpc.SessionSubscribeParams) (rpc.SessionSubscribeResult, error) {
	if p.SinceSeq == 0 && p.Tail > 0 {
		// Seq is 1-based and gapless, so the last Tail frames follow
		// last-Tail (#614).
		if last, _ := host.JournalTail(sub.Dir); last > 0 {
			p.SinceSeq = max(last-p.Tail, 0)
		}
	}
	state := func(t domain.Ticket) error {
		return sub.Send(rpc.SessionEvent{Type: rpc.EventState, Status: t.Status, Resolution: t.Resolution, First: p.SinceSeq + 1})
	}
	if err := state(t); err != nil {
		return rpc.SessionSubscribeResult{}, err
	}
	path := filepath.Join(sub.Dir, host.JournalFile)
	var watcher *fsnotify.Watcher
	var writes <-chan fsnotify.Event
	var watchErrors <-chan error
	defer func() {
		if watcher != nil {
			_ = watcher.Close()
		}
	}()
	ev := rpc.EventDecoder{Redact: sub.Redact}
	var off int64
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
			if err := sub.Send(out); err != nil {
				return rpc.SessionSubscribeResult{}, err
			}
			res.Seq = fr.Seq
		}
		if last.Status == domain.StatusClosed {
			// Frames read after the close was seen are the last ones.
			res.Closed, res.Resolution = true, last.Resolution
			return res, nil
		}
		var fallback <-chan time.Time
		if watcher == nil || sub.Changes == nil {
			fallback = sub.Clock.After(subscribePoll)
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
			case ev := <-sub.Changes:
				if ev.ID == p.ID {
					break awaitChange
				}
			case <-sub.Lagged:
				return rpc.SessionSubscribeResult{}, fmt.Errorf("session state subscription lagged; reconnect to resume")
			}
		}
		t, err := sub.Get(ctx, p.ID)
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
