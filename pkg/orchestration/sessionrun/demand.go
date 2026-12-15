package sessionrun

import (
	"context"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// ListTickets is the read side of the work queue used for session demand.
type ListTickets func(context.Context, store.Filter) ([]domain.Ticket, error)

// ScaleDemand counts ready work for the pool and, if keyed, for each
// repo. Work reserved for a parked session cannot go to a new one.
func ScaleDemand(ctx context.Context, list ListTickets, name string, p config.Pool, parked []scaleplan.Parked) (int, map[string]int, error) {
	reserved := make(map[string]bool, len(parked))
	for _, ps := range parked {
		reserved[ps.ID] = true
	}
	count := func(f store.Filter) (int, error) {
		f.Project, f.Pool, f.Ready, f.Limit = p.Project, name, true, p.MaxSessions+len(parked)
		ts, err := list(ctx, f)
		return len(slices.DeleteFunc(ts, func(t domain.Ticket) bool { return reserved[t.Holder] })), err
	}
	ready, err := count(store.Filter{})
	if err != nil || len(p.Repos) == 0 {
		return ready, nil, err
	}
	keys := p.RepoKeys()
	byRepo := map[string]int{}
	for _, key := range keys {
		if byRepo[key], err = count(store.Filter{Repo: key}); err != nil {
			return 0, nil, err
		}
	}
	byRepo[""], err = count(store.Filter{RepoNotIn: keys})
	return ready, byRepo, err
}

// ParkingTicket is the open ticket this session is waiting for: one that
// waits with resume for it, or one it deferred to a future time. "" if none.
func ParkingTicket(ctx context.Context, list ListTickets, project func() string, id string, now func() time.Time) string {
	kinds := []domain.Kind{domain.KindTask, domain.KindStep}
	// A wait with resume names the session in the ticket's fields.
	ts, err := list(ctx, store.Filter{
		Project: project(), Kinds: kinds, Status: domain.StatusOpen, Query: id, Limit: store.NoLimit,
	})
	if err != nil {
		return ""
	}
	for _, t := range ts {
		if w := domain.WaitOf(t); w != nil && w.Resume && w.Session == id {
			return t.ID
		}
	}
	// A timed defer the session made is assigned back to it.
	ts, err = list(ctx, store.Filter{Project: project(), Kinds: kinds, Status: domain.StatusOpen, Holder: id})
	if err != nil {
		return ""
	}
	at := now()
	for _, t := range ts {
		if domain.WaitOf(t) == nil && t.DeferUntil.After(at) {
			return t.ID
		}
	}
	return ""
}

// ReadyParked finds each parked session's first ready ticket in the same
// priority order as the ordinary single-holder query. The first match
// per holder supplies the resumption timestamp, not the globally oldest
// ticket. An unsuccessful batch falls back to the original point reads.
func ReadyParked(ctx context.Context, list ListTickets, project string, parked []scaleplan.Parked) []scaleplan.ReadyParked {
	var ready []scaleplan.ReadyParked
	for batch := range slices.Chunk(parked, 32) {
		if len(batch) > 1 {
			holders := make([]string, 0, len(batch))
			for _, ps := range batch {
				holders = append(holders, ps.ID)
			}
			rows, err := list(ctx, store.Filter{Project: project, Holders: holders, Ready: true, Limit: store.NoLimit})
			if err == nil {
				first := make(map[string]time.Time, len(batch))
				for _, t := range rows {
					if _, ok := first[t.Holder]; !ok {
						first[t.Holder] = t.UpdatedAt
					}
				}
				for _, ps := range batch {
					if at, ok := first[ps.ID]; ok {
						ready = append(ready, scaleplan.ReadyParked{Parked: ps, Since: at.UnixNano()})
					}
				}
				continue
			}
		}
		for _, ps := range batch {
			rows, err := list(ctx, store.Filter{Project: project, Holder: ps.ID, Ready: true, Limit: 1})
			if err == nil && len(rows) > 0 {
				ready = append(ready, scaleplan.ReadyParked{Parked: ps, Since: rows[0].UpdatedAt.UnixNano()})
			}
		}
	}
	return ready
}
