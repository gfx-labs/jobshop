package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// editSession retries from fresh fields. Only background saves detach writes from cancellation.
func (c *Controller) editSession(ctx, writeCtx context.Context, actor, id string, fn func(*domain.SessionFields)) error {
	for range 5 {
		t, f, err := c.loadSession(ctx, id)
		if err != nil {
			return err
		}
		fn(&f)
		b, err := json.Marshal(f)
		if err != nil {
			return err
		}
		_, err = c.store.Update(writeCtx, actor, id, store.Update{Fields: b, IfRevision: t.Revision})
		if !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: session %s kept changing", domain.ErrConflict, id)
}

func (c *Controller) setPackMeta(ctx context.Context, actor, id, pack string, value any) (domain.Ticket, error) {
	return c.editMeta(ctx, actor, id, func(_ domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		b, err := json.Marshal(value)
		m[pack] = b
		return true, err
	})
}

// editMeta replays the edit on conflict. Returning false skips the write.
func (c *Controller) editMeta(ctx context.Context, actor, id string, edit func(domain.Ticket, map[string]json.RawMessage) (bool, error)) (domain.Ticket, error) {
	for attempt := 0; ; attempt++ {
		t, err := c.store.Get(ctx, id)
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
		t, err = c.store.Update(ctx, actor, id, store.Update{Meta: b, IfRevision: t.Revision})
		if attempt >= 5 || !errors.Is(err, domain.ErrConflict) {
			return t, err
		}
	}
}
