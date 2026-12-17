package ticketstore

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// SetResources replaces the resource capacities and provider names in
// one transaction.
func (s *Core) SetResources(ctx context.Context, r domain.ResourceConfig) (err error) {
	defer slow(ctx, "set_resources", "", time.Now(), &err)
	caps := r.Caps
	return s.tx(ctx, func(db DBTX) error {
		if err := setProviders(ctx, db, r.Providers); err != nil {
			return err
		}
		if err := execSQL(ctx, db, deleteResourceCapsSQL); err != nil {
			return err
		}
		for _, name := range slices.Sorted(maps.Keys(caps)) {
			n := caps[name]
			if n <= 0 {
				return fmt.Errorf("%w: resource %s: capacity must be > 0", domain.ErrInvalid, name)
			}
			if err := execSQL(ctx, db, insertResourceCapSQL, name, int64(n)); err != nil {
				return err
			}
		}
		return nil
	})
}

// Resources reports key use, resource waits and slots (pool's only when
// pool is set, with its demand).
func (s *Core) Resources(ctx context.Context, pool string) (r domain.ResourceReport, err error) {
	defer slow(ctx, "resources", "", time.Now(), &err)
	use, err := s.resourceUse(ctx)
	if err != nil {
		return r, err
	}
	r.Use = use
	if r.Waits, err = s.resourceWaits(ctx, use); err != nil {
		return r, err
	}
	if r.Slots, err = s.slots(ctx, pool); err != nil {
		return r, err
	}
	if pool != "" {
		if r.Demand, err = s.slotDemand(ctx, pool, r.Slots); err != nil {
			return r, err
		}
	}
	return r, nil
}

// resourceUse reports every key held or waited on, with its capacity.
func (s *Core) resourceUse(ctx context.Context) ([]domain.ResourceUse, error) {
	capOf := map[string]int{}
	if err := eachQuery(ctx, s.engine.Reader, resourceCapsSQL, func(r *sql.Rows) error {
		var name string
		var capN int64
		if err := r.Scan(&name, &capN); err != nil {
			return err
		}
		capOf[name] = int(capN)
		return nil
	}); err != nil {
		return nil, err
	}
	by := map[string]*domain.ResourceUse{}
	get := func(k string) *domain.ResourceUse {
		u, ok := by[k]
		if !ok {
			c, exact := capOf[k]
			if !exact {
				c = capOf[domain.ResourceName(k)]
			}
			u = &domain.ResourceUse{Key: k, Capacity: c}
			by[k] = u
		}
		return u
	}
	if err := eachQuery(ctx, s.engine.Reader, resourceUseSQL, func(r *sql.Rows) error {
		var k string
		var held int64
		if err := r.Scan(&k, &held); err != nil {
			return err
		}
		get(k).Held = int(held)
		return nil
	}); err != nil {
		return nil, err
	}
	if err := eachQuery(ctx, s.engine.Reader, resourceWaitingSQL, func(r *sql.Rows) error {
		var k string
		var waiting int64
		if err := r.Scan(&k, &waiting); err != nil {
			return err
		}
		get(k).Waiting = int(waiting)
		return nil
	}); err != nil {
		return nil, err
	}
	out := make([]domain.ResourceUse, 0, len(by))
	for _, k := range slices.Sorted(maps.Keys(by)) {
		out = append(out, *by[k])
	}
	return out, nil
}

// resourceWaits lists tickets waiting on a full resource key, in claim
// order per key (#408). A ticket naming several full keys is listed under
// the first.
func (s *Core) resourceWaits(ctx context.Context, use []domain.ResourceUse) ([]domain.ResourceWait, error) {
	full := map[string]domain.ResourceUse{}
	for _, u := range use {
		if u.Capacity > 0 && u.Held >= u.Capacity {
			full[u.Key] = u
		}
	}
	if len(full) == 0 {
		return nil, nil
	}
	var out []domain.ResourceWait
	seen := map[string]bool{}
	ahead := map[string]int{}
	err := eachQuery(ctx, s.engine.Reader, resourceWaitersSQL, func(r *sql.Rows) error {
		var id, rkey string
		if err := r.Scan(&id, &rkey); err != nil {
			return err
		}
		u, ok := full[rkey]
		if !ok || seen[id] {
			return nil
		}
		seen[id] = true
		out = append(out, domain.ResourceWait{Ticket: id, Key: rkey, Ahead: ahead[rkey], Held: u.Held, Capacity: u.Capacity})
		ahead[rkey]++
		return nil
	}, NS(s.now()))
	return out, err
}
