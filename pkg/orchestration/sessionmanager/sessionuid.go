package sessionmanager

import (
	"context"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Per-session isolation (#540): see execution/session/slot.go. The slot is part of
// the session's durable fields, so choosing it stays here: NewSession
// holds c.Super.slotMu from the pick until the row is created.

// slotStore reads the slots of open sessions from the store. It
// implements session.SlotSource.
type slotStore struct{ store Tickets }

// UsedSlots is the slots of pool's open sessions.
func (s slotStore) UsedSlots(ctx context.Context, pool string) (map[int]bool, error) {
	open, err := s.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
	if err != nil {
		return nil, err
	}
	used := map[int]bool{}
	for _, t := range open {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil && f.Slot != nil {
			used[*f.Slot] = true
		}
	}
	return used, nil
}

// SlotCapacity is how many more sessions pool may start, or -1 for no
// per-session limit.
func (c *Manager) SlotCapacity(ctx context.Context, cfg *config.Config, pool string) int {
	u := cfg.IsolationFor(pool).User
	if u == nil || u.Slots() == 0 {
		return -1
	}
	n, err := session.FreeSlots(ctx, slotStore{c.Store}, pool, u.Slots())
	if err != nil {
		return 0
	}
	return n
}

// ErrSlotsFull is a pool whose per-session range is all in use.
var ErrSlotsFull = errors.New("per_session range full")

// sessionSlot picks a slot for a new session of pool, or nil when the
// pool does not use per-session ids. Called under c.Super.slotMu by NewSession,
// so two creates cannot pick the same slot.
func (c *Manager) sessionSlot(ctx context.Context, cfg *config.Config, pool string) (*int, error) {
	u := cfg.IsolationFor(pool).User
	if u == nil || u.Slots() == 0 {
		return nil, nil
	}
	s, ok, err := session.AllocSlot(ctx, slotStore{c.Store}, pool, u.Slots())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: pool %s uses all %d per-session ids", ErrSlotsFull, pool, u.Slots())
	}
	return &s, nil
}
