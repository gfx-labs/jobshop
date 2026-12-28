package triggers

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// tickReads are the store reads the triggers of one Run share (#1520).
// Each trigger used to list its own open tickets, so a tick with N
// triggers took the reader pool about 3N times (151 waits, 1.6s on
// 2026-12-28). One tickReads lives for one Run, under the tick lock, and
// is carried on the ctx the evaluation gets; evaluations that start
// elsewhere (trigger.list, a check replay, an event) have none and read
// the store directly. Triggers do not read each other's tickets, and what
// one fires in a Run is not in another's lists until the next tick.
type tickReads struct {
	s store.Store
	// scan is the memo the scan triggers of the Run share.
	scan *scanReads

	open      map[string][]domain.Ticket // open tickets by meta.trigger.name
	openReady bool
}

type readsKey struct{}

// withReads returns ctx carrying a fresh tickReads for s.
func withReads(ctx context.Context, s store.Store) context.Context {
	return context.WithValue(ctx, readsKey{}, &tickReads{s: s, scan: &scanReads{s: s}})
}

// readsOf is the tickReads on ctx, nil outside a Run.
func readsOf(ctx context.Context) *tickReads {
	r, _ := ctx.Value(readsKey{}).(*tickReads)
	return r
}

// openOf returns the open and in-progress tasks, runs and messages that
// trigger name filed, from one list for every trigger. Open ones come
// before in-progress ones, as the per-status lists did.
func (r *tickReads) openOf(ctx context.Context, name string) ([]domain.Ticket, error) {
	if !r.openReady {
		ts, err := r.s.List(ctx, store.Filter{
			// Timers file tasks, runs, or command messages (see Eval).
			Kinds:    []domain.Kind{domain.KindTask, domain.KindRun, domain.KindMessage},
			Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress},
			Limit:    store.NoLimit,
		})
		if err != nil {
			return nil, err
		}
		r.open = map[string][]domain.Ticket{}
		for _, status := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
			for _, t := range ts {
				if n := MetaString(t.Meta, Pack, "name"); n != "" && t.Status == status {
					r.open[n] = append(r.open[n], t)
				}
			}
		}
		r.openReady = true
	}
	return r.open[name], nil
}
