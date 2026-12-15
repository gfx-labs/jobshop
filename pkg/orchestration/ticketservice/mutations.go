package ticketservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// EditSession retries from fresh fields. Only background saves detach writes from cancellation.
func (s *Service) EditSession(ctx, writeCtx context.Context, actor, id string, fn func(*domain.SessionFields)) error {
	for range 5 {
		t, f, err := s.LoadSession(ctx, id)
		if err != nil {
			return err
		}
		fn(&f)
		b, err := json.Marshal(f)
		if err != nil {
			return err
		}
		_, err = s.Store.Update(writeCtx, actor, id, store.Update{Fields: b, IfRevision: t.Revision})
		if !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: session %s kept changing", domain.ErrConflict, id)
}

// SetPackMeta replaces one pack without overwriting concurrent edits to other packs.
func (s *Service) SetPackMeta(ctx context.Context, actor, id, pack string, value any) (domain.Ticket, error) {
	return s.EditMeta(ctx, actor, id, func(_ domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		b, err := json.Marshal(value)
		m[pack] = b
		return true, err
	})
}

// EditMeta replays the edit on conflict. Returning false skips the write.
func (s *Service) EditMeta(ctx context.Context, actor, id string, edit func(domain.Ticket, map[string]json.RawMessage) (bool, error)) (domain.Ticket, error) {
	for attempt := 0; ; attempt++ {
		t, err := s.Store.Get(ctx, id)
		if err != nil {
			return t, err
		}
		m := domain.MetaMap(t.Meta)
		if m == nil {
			m = map[string]json.RawMessage{}
		}
		if changed, err := edit(t, m); err != nil || !changed {
			return t, err
		}
		b, err := json.Marshal(m)
		if err != nil {
			return t, err
		}
		t, err = s.Store.Update(ctx, actor, id, store.Update{Meta: b, IfRevision: t.Revision})
		if attempt >= 5 || !errors.Is(err, domain.ErrConflict) {
			return t, err
		}
	}
}

// LoadSession reads the ticket and fields at the same revision.
func (s *Service) LoadSession(ctx context.Context, id string) (domain.Ticket, domain.SessionFields, error) {
	t, err := s.Store.Get(ctx, id)
	if err != nil {
		return t, domain.SessionFields{}, err
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	return t, f, err
}
