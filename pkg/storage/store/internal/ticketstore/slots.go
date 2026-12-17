package ticketstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Provider-owned slots (#407). See store.Slot.

// setProviders replaces the provider resource names.
func setProviders(ctx context.Context, db DBTX, names []string) error {
	if err := execSQL(ctx, db, deleteResourceProvidersSQL); err != nil {
		return err
	}
	for _, n := range slices.Compact(slices.Sorted(slices.Values(names))) {
		if err := execSQL(ctx, db, insertResourceProviderSQL, n); err != nil {
			return err
		}
	}
	return nil
}

// Slot applies one slot event.
func (s *Core) Slot(ctx context.Context, actor string, e domain.SlotEvent) (sl domain.Slot, reopened string, err error) {
	defer slow(ctx, "slot", "", time.Now(), &err)
	switch e.Op {
	case domain.SlotAdd:
		sl, err = s.addSlot(ctx, e.Pool, e.ID, e.Env)
		return sl, "", err
	case domain.SlotRemove:
		sl, err = s.removeSlot(ctx, e.Pool, e.ID)
		return sl, "", err
	case domain.SlotUnhealthy:
		return s.slotUnhealthy(ctx, actor, e.Pool, e.ID, e.Reason)
	case domain.SlotReset:
		sl, err = s.slotReset(ctx, e.Pool, e.ID, e.OK)
		return sl, "", err
	case domain.SlotHealth:
		sl, err = s.slotHealthFailed(ctx, e.Pool, e.ID)
		return sl, "", err
	}
	return domain.Slot{}, "", fmt.Errorf("%w: slot op %q", domain.ErrInvalid, e.Op)
}

func slotOf(r resourceSlotRow) domain.Slot {
	sl := domain.Slot{
		Pool: r.Pool, ID: r.ID, State: r.State, Ticket: r.Ticket, Fence: r.Fence,
		Removing: r.Removing != 0, UpdatedAt: FromNS(r.UpdatedAt),
	}
	_ = json.Unmarshal([]byte(r.Env), &sl.Env)
	return sl
}

func checkSlot(pool, id string) error {
	if pool == "" || id == "" {
		return fmt.Errorf("%w: resource and slot id are required", domain.ErrInvalid)
	}
	return nil
}

func (s *Core) getSlot(ctx context.Context, db DBTX, pool, id string) (resourceSlotRow, error) {
	r, err := scanSlot(db.QueryRowContext(ctx, getSlotSQL, pool, id))
	if errors.Is(err, sql.ErrNoRows) {
		return r, fmt.Errorf("%w: slot %s/%s", domain.ErrNotFound, pool, id)
	}
	return r, err
}

func (s *Core) writeSlot(ctx context.Context, db DBTX, r resourceSlotRow) error {
	return execSQL(ctx, db, updateSlotSQL, r.State, r.Env, r.Ticket, r.Fence, r.Removing, NS(s.now()), r.Pool, r.ID)
}

// addSlot adds a ready slot or updates a known one's env. A gone slot,
// or one marked removing, is back in service.
func (s *Core) addSlot(ctx context.Context, pool, id string, env map[string]string) (out domain.Slot, err error) {
	if err := checkSlot(pool, id); err != nil {
		return out, err
	}
	if env == nil {
		env = map[string]string{}
	}
	b, err := json.Marshal(env)
	if err != nil {
		return out, err
	}
	err = s.tx(ctx, func(db DBTX) error {
		r, err := s.getSlot(ctx, db, pool, id)
		switch {
		case errors.Is(err, domain.ErrNotFound):
			if err := execSQL(ctx, db, insertSlotSQL, pool, id, string(b), NS(s.now())); err != nil {
				return err
			}
		case err != nil:
			return err
		default:
			r.Env, r.Removing = string(b), 0
			if r.State == domain.SlotGone {
				r.State, r.Ticket, r.Fence = domain.SlotReady, "", 0
			}
			if err := s.writeSlot(ctx, db, r); err != nil {
				return err
			}
		}
		r, err = s.getSlot(ctx, db, pool, id)
		out = slotOf(r)
		return err
	})
	return out, err
}

// removeSlot deletes a slot that no claim holds; a held or releasing
// one is marked removing and deleted when its claim ends.
func (s *Core) removeSlot(ctx context.Context, pool, id string) (out domain.Slot, err error) {
	if err := checkSlot(pool, id); err != nil {
		return out, err
	}
	err = s.tx(ctx, func(db DBTX) error {
		r, err := s.getSlot(ctx, db, pool, id)
		if err != nil {
			return err
		}
		if r.State == domain.SlotHeld || r.State == domain.SlotReleasing {
			r.Removing = 1
			out = slotOf(r)
			return s.writeSlot(ctx, db, r)
		}
		out = slotOf(r)
		out.State = domain.SlotGone
		return execSQL(ctx, db, deleteSlotSQL, pool, id)
	})
	return out, err
}

// slotUnhealthy marks a slot gone. If a live claim holds it, the ticket
// is reopened in the same transaction without counting a step failure:
// the infrastructure failed, not the work.
func (s *Core) slotUnhealthy(ctx context.Context, actor, pool, id, reason string) (out domain.Slot, reopened string, err error) {
	if err := checkSlot(pool, id); err != nil {
		return out, "", err
	}
	err = s.tx(ctx, func(db DBTX) error {
		r, err := s.getSlot(ctx, db, pool, id)
		if err != nil {
			return err
		}
		if r.State == domain.SlotHeld && r.Ticket != "" {
			t, err := s.get(ctx, db, r.Ticket)
			if err != nil && !errors.Is(err, domain.ErrNotFound) {
				return err
			}
			if err == nil && t.Status == domain.StatusInProgress && t.Fence == r.Fence {
				_, err := s.mutate(ctx, db, t.ID, actor, "release", func(t *domain.Ticket) (any, error) {
					reopenTicket(t)
					return map[string]any{"reason": "resource unhealthy", "slot": pool + "/" + id}, nil
				})
				if err != nil {
					return err
				}
				note := fmt.Sprintf("Resource %s slot %s went unhealthy: %s. Requeued without counting a failed attempt.", pool, id, reason)
				if err := s.note(ctx, db, t.ID, note); err != nil {
					return err
				}
				reopened = t.ID
			}
		}
		if r.Removing != 0 {
			out = slotOf(r)
			out.State = domain.SlotGone
			return execSQL(ctx, db, deleteSlotSQL, pool, id)
		}
		r.State, r.Ticket, r.Fence = domain.SlotGone, "", 0
		out = slotOf(r)
		return s.writeSlot(ctx, db, r)
	})
	return out, reopened, err
}

// slotHealthFailed marks a ready slot gone after a failed health check
// (JOB-204). A slot in any other state is returned as it is: a claim
// took it while the check ran, and the reset after that claim checks it.
func (s *Core) slotHealthFailed(ctx context.Context, pool, id string) (out domain.Slot, err error) {
	if err := checkSlot(pool, id); err != nil {
		return out, err
	}
	err = s.tx(ctx, func(db DBTX) error {
		r, err := s.getSlot(ctx, db, pool, id)
		if err != nil {
			return err
		}
		if r.State != domain.SlotReady {
			out = slotOf(r)
			return nil
		}
		r.State = domain.SlotGone
		out = slotOf(r)
		return s.writeSlot(ctx, db, r)
	})
	return out, err
}

// slots lists every slot, or pool's when set.
func (s *Core) slots(ctx context.Context, pool string) ([]domain.Slot, error) {
	rs, err := scanMany(ctx, s.engine.Reader, listSlotsSQL, scanSlot)
	if err != nil {
		return nil, err
	}
	out := make([]domain.Slot, 0, len(rs))
	for _, r := range rs {
		if pool == "" || r.Pool == pool {
			out = append(out, slotOf(r))
		}
	}
	return out, nil
}

// ReleaseSlots moves held slots whose claim ended to releasing and
// returns all releasing slots. A claim can end on many paths (close,
// release, lease expiry, dead holder); reading the ticket here covers
// all of them without a hook in each.
func (s *Core) ReleaseSlots(ctx context.Context) (out []domain.Slot, err error) {
	defer slow(ctx, "release_slots", "", time.Now(), &err)
	err = s.tx(ctx, func(db DBTX) error {
		out = nil // tx may rerun this after a lost write race
		if err := execSQL(ctx, db, markSlotsReleasingSQL, NS(s.now())); err != nil {
			return err
		}
		rs, err := scanMany(ctx, db, listSlotsSQL, scanSlot)
		if err != nil {
			return err
		}
		for _, r := range rs {
			if r.State == domain.SlotReleasing {
				out = append(out, slotOf(r))
			}
		}
		return nil
	})
	return out, err
}

// slotReset records the provider's reset of a releasing slot.
func (s *Core) slotReset(ctx context.Context, pool, id string, ok bool) (out domain.Slot, err error) {
	if err := checkSlot(pool, id); err != nil {
		return out, err
	}
	err = s.tx(ctx, func(db DBTX) error {
		r, err := s.getSlot(ctx, db, pool, id)
		if err != nil {
			return err
		}
		if r.State != domain.SlotReleasing {
			return fmt.Errorf("%w: slot %s/%s is %s, not releasing", domain.ErrConflict, pool, id, r.State)
		}
		if r.Removing != 0 {
			out = slotOf(r)
			out.State = domain.SlotGone
			return execSQL(ctx, db, deleteSlotSQL, pool, id)
		}
		r.Ticket, r.Fence = "", 0
		r.State = domain.SlotGone
		if ok {
			r.State = domain.SlotReady
		}
		out = slotOf(r)
		return s.writeSlot(ctx, db, r)
	})
	return out, err
}

// slotDemand reports a provider resource's demand from its slots.
func (s *Core) slotDemand(ctx context.Context, pool string, slots []domain.Slot) (domain.SlotDemand, error) {
	var d domain.SlotDemand
	var waiting, oldest int64
	if err := s.engine.Reader.QueryRowContext(ctx, providerDemandSQL, pool).Scan(&waiting, &oldest); err != nil {
		return d, err
	}
	d.Waiting = int(waiting)
	d.OldestWait = FromNS(oldest)
	for _, r := range slots {
		switch r.State {
		case domain.SlotReady:
			d.Ready++
		case domain.SlotHeld:
			d.Held++
		}
	}
	return d, nil
}

// takeSlots holds one ready slot of each provider resource t needs, in
// the claim transaction. No ready slot is a conflict: another claimer
// took the last one, and the transaction rolls back.
func (s *Core) takeSlots(ctx context.Context, db DBTX, t domain.Ticket) error {
	names, err := scanStrings(ctx, db, ticketProviderResourcesSQL, t.ID)
	if err != nil {
		return err
	}
	for _, n := range names {
		_, err := scanSlot(db.QueryRowContext(ctx, takeSlotSQL, t.ID, t.Fence, NS(s.now()), n))
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %s: no ready %s slot", domain.ErrConflict, t.ID, n)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
