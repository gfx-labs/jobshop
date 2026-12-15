package workflow

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

// WaitHost supplies live settings and snapshots. Only Apply writes tickets.
type WaitHost struct {
	Clock   clock.Clock
	Log     *slog.Logger
	Every   func() time.Duration
	List    func(context.Context) ([]domain.Ticket, error)
	Sources Sources
	Apply   func(context.Context, domain.Ticket, *domain.Wait, Decision) error
}

// WaitPump serializes passes without blocking incoming wakes. Its zero value
// is ready for requests, even before Run starts.
type WaitPump struct {
	Wakes
	passMu sync.Mutex
}

// Run reconciles all waits at startup, on deadlines and on full wakes.
// A targeted wake reconciles only waits on the named subjects.
func (p *WaitPump) Run(ctx context.Context, h WaitHost) {
	p.mu.Lock()
	wake := p.channelLocked()
	p.mu.Unlock()
	next := Pending{All: true}
	for {
		p.Reconcile(ctx, h, next)
		select {
		case <-ctx.Done():
			return
		case <-h.Clock.After(h.nextDue(ctx)):
			next = Pending{All: true}
		case <-wake:
			next = p.Take()
		}
	}
}

// Reconcile holds the pass lock from the snapshot read through the last
// revision-checked write. A wake during the pass stays queued for the next one.
func (p *WaitPump) Reconcile(ctx context.Context, h WaitHost, pending Pending) {
	if !pending.All && len(pending.Subjects) == 0 {
		return
	}
	p.passMu.Lock()
	defer p.passMu.Unlock()
	ts, err := h.List(ctx)
	if err != nil {
		if ctx.Err() == nil {
			h.Log.WarnContext(ctx, "waits: list", "err", err)
		}
		return
	}
	// Start the cache after listing so every observation is newer than
	// the snapshots it is applied to (JOB-144).
	pass := NewPass(h.Sources)
	for _, t := range ts {
		w := domain.WaitOf(t)
		if w == nil || (!pending.All && !Names(w, pending.Subjects)) {
			continue
		}
		d := Evaluate(ctx, pass, *w, h.Clock.Now().UTC())
		if err := h.Apply(ctx, t, w, d); err != nil && ctx.Err() == nil {
			h.Log.WarnContext(ctx, "waits: evaluate", "ticket", t.ID, "err", err)
		}
	}
}

// Read again after applying decisions: cleared waits and escalated timeouts
// must no longer set the timer.
func (h WaitHost) nextDue(ctx context.Context) time.Duration {
	ts, err := h.List(ctx)
	if err != nil {
		return h.Every()
	}
	var ws []domain.Wait
	for _, t := range ts {
		if w := domain.WaitOf(t); w != nil {
			ws = append(ws, *w)
		}
	}
	return NextDue(ws, h.Clock.Now(), h.Every())
}
