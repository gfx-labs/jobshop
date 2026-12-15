package sessionmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// editSession retries from fresh fields. Only background saves detach writes from cancellation.
func (c *Manager) editSession(ctx, writeCtx context.Context, actor, id string, fn func(*domain.SessionFields)) error {
	for range 5 {
		t, f, err := c.LoadSession(ctx, id)
		if err != nil {
			return err
		}
		fn(&f)
		b, err := json.Marshal(f)
		if err != nil {
			return err
		}
		_, err = c.Store.Update(writeCtx, actor, id, store.Update{Fields: b, IfRevision: t.Revision})
		if !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: session %s kept changing", domain.ErrConflict, id)
}

// SetCordon writes a session's cordon (nil lifts it) with a revision check,
// so a concurrent fields write by the runner is not lost.
func (c *Manager) SetCordon(ctx context.Context, actor, id string, cd *domain.Cordon) error {
	err := c.editSession(ctx, ctx, actor, id, func(f *domain.SessionFields) { f.Cordoned = cd })
	if err == nil {
		c.Super.WakeRunner(id)
	}
	return err
}

// SessionCordon reads a session's cordon from the store; nil when in
// rotation or unreadable.
func (c *Manager) SessionCordon(ctx context.Context, id string) *domain.Cordon {
	_, f, err := c.LoadSession(ctx, id)
	if err != nil {
		return nil
	}
	return f.Cordoned
}

// cordonedWork is what a cordoned session may still take: its in-progress
// ticket, then a ticket pre-assigned to it (only with --force). Zero id
// means nothing.
func (c *Manager) cordonedWork(ctx context.Context, id string) string {
	for _, st := range []domain.Status{domain.StatusInProgress, domain.StatusOpen} {
		held, err := c.Store.List(ctx, store.Filter{Holder: id, Status: st, Limit: 1})
		if err == nil && len(held) > 0 {
			return held[0].ID
		}
	}
	return ""
}
