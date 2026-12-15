package ticketservice

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// upsertMetaPack holds the key of a ticket made by ticket.upsert (#577):
// meta.upsert.key.
const upsertMetaPack = "upsert"

// Upsert serializes reports so concurrent callers create one open task per key.
// Closing goes through the caller's normal ticket close path, including hooks.
func (s *Service) Upsert(ctx context.Context, actor string, p rpc.UpsertParams, closeTicket func(context.Context, rpc.CloseParams) (domain.Ticket, error)) (rpc.UpsertResult, error) {
	s.upsertMu.Lock()
	defer s.upsertMu.Unlock()
	// Upsert never makes a second open ticket for a key, so the newest
	// one is the open one if any is open.
	found, err := s.Store.List(ctx, store.Filter{Project: p.Project, MetaPack: upsertMetaPack, MetaKey: "key", MetaValue: p.Key, Order: store.OrderNewest, Limit: 1})
	if err != nil {
		return rpc.UpsertResult{}, err
	}
	var cur *domain.Ticket
	if len(found) > 0 && found[0].Status != domain.StatusClosed {
		cur = &found[0]
	}
	if p.Close {
		if cur == nil {
			return rpc.UpsertResult{Op: "none"}, nil
		}
		if note := joinNonEmpty(p.Title, p.Body); note != "" {
			if _, err := s.Store.AddComment(ctx, actor, cur.ID, note); err != nil {
				return rpc.UpsertResult{}, err
			}
		}
		t, err := closeTicket(ctx, rpc.CloseParams{ID: cur.ID, Resolution: p.Resolution})
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		return rpc.UpsertResult{Op: "closed", Ticket: &t}, nil
	}
	if p.Title == "" {
		return rpc.UpsertResult{}, fmt.Errorf("%w: upsert needs a title", domain.ErrInvalid)
	}
	if cur == nil {
		meta, err := json.Marshal(map[string]map[string]string{upsertMetaPack: {"key": p.Key}})
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		t, err := s.Store.Create(ctx, actor, store.NewTicket{
			Project: p.Project, Kind: domain.KindTask, Title: p.Title, Body: p.Body,
			Pool: p.Pool, Labels: p.Labels, Meta: meta,
		})
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		return rpc.UpsertResult{Op: "created", Ticket: &t}, nil
	}
	op := "unchanged"
	var u store.Update
	if cur.Title != p.Title {
		u.Title = &p.Title
	}
	if cur.Body != p.Body {
		u.Body = &p.Body
	}
	if u.Title != nil || u.Body != nil {
		t, err := s.Store.Update(ctx, actor, cur.ID, u)
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		cur, op = &t, "updated"
	}
	for _, l := range p.Labels {
		if slices.Contains(cur.Labels, l) {
			continue
		}
		if _, err := s.Store.Update(ctx, actor, cur.ID, store.Update{AddLabels: []string{l}}); err != nil {
			return rpc.UpsertResult{}, err
		}
		cur.Labels = append(cur.Labels, l)
		op = "updated"
	}
	return rpc.UpsertResult{Op: op, Ticket: cur}, nil
}

func joinNonEmpty(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	return a + "\n\n" + b
}
