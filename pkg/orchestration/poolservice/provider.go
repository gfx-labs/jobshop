package poolservice

import (
	"context"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ProviderPass is one supervisor pass over provider resources.
func (c *Service) ProviderPass(ctx context.Context, cfg *config.Config) {
	if len(cfg.ResourceProviders()) == 0 {
		return
	}
	c.resetSlots(ctx, cfg)
	c.checkSlots(ctx, cfg)
	c.slots.Pass(ctx, cfg)
	// A slot can turn ready here, which readies the tickets waiting on
	// it. No ticket write says so, so wake the idle runners (JOB-197).
	c.d.Scheduler.WakeAllPools()
}

// resetSlots asks the provider to reset each slot whose claim ended,
// once: ok -> ready, failure -> gone. The call runs outside the tick
// (JOB-103), one per slot; the pass that finds it finished records it,
// so a slot is never reset twice. Providers bound calls with timeout.
func (c *Service) resetSlots(ctx context.Context, cfg *config.Config) {
	rel, err := c.d.Store.ReleaseSlots(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.d.Log.ErrorContext(ctx, "release slots", "err", err)
		}
		return
	}
	for _, sl := range rel {
		r, ok := cfg.Resources[sl.Pool]
		if !ok || r.Provider == nil || sl.Removing {
			// No provider any more, or removed while held: nothing to
			// reset. SlotReset deletes a removing slot.
			_, _, _ = c.d.Store.Slot(ctx, "", domain.SlotEvent{Op: domain.SlotReset, Pool: sl.Pool, ID: sl.ID, OK: !ok || r.Provider == nil})
			continue
		}
		p := r.Provider
		key := "slot\x00" + sl.Pool + "\x00" + sl.ID
		call := slotprovider.Call{Op: "reset", Resource: sl.Pool, Slot: sl.ID, Env: sl.Env}
		v, done := c.providerResult(key, p.Timeout.Or(config.DefaultProviderTimeout), func(ctx context.Context) any {
			return c.slots.Call(ctx, p, call)
		})
		if !done {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		err, _ := v.(error)
		if err != nil {
			c.d.Log.WarnContext(ctx, "resource reset failed: slot gone", "resource", sl.Pool, "slot", sl.ID, "err", err)
		}
		if _, _, serr := c.d.Store.Slot(ctx, "", domain.SlotEvent{Op: domain.SlotReset, Pool: sl.Pool, ID: sl.ID, OK: err == nil}); serr != nil {
			c.d.Log.ErrorContext(ctx, "record slot reset", "resource", sl.Pool, "slot", sl.ID, "err", serr)
		}
	}
}

// providerResult also picks up inline results on this pass. A running call
// keeps its key until a later pass consumes its result.
func (c *Service) providerResult(key string, timeout time.Duration, call func(context.Context) any) (any, bool) {
	calls := c.d.Calls()
	if v, ok := calls.Take(key); ok {
		return v, true
	}
	calls.Go(key, "provider", timeout, true, call)
	return calls.Take(key)
}

// healthResult is a finished health check and the slot state it ran on.
type healthResult struct {
	err error
	at  time.Time // the slot's UpdatedAt when the check started
}

// checkSlots runs the provider's health check on each ready slot idle
// health_every since its last check or state change (JOB-204), off the
// pass, one per slot. A failure takes the slot out of the pool (gone).
// A result for a slot that changed while the check ran (claimed, reset,
// re-added) is dropped: the check no longer says anything about it.
func (c *Service) checkSlots(ctx context.Context, cfg *config.Config) {
	rep, err := c.d.Store.Resources(ctx, "")
	if err != nil {
		if ctx.Err() == nil {
			c.d.Log.ErrorContext(ctx, "read slots for health checks", "err", err)
		}
		return
	}
	sp := c.slots
	for _, sl := range sp.HealthDue(cfg, rep.Slots) {
		p := cfg.Resources[sl.Pool].Provider
		key := "health\x00" + sl.Pool + "\x00" + sl.ID
		call := slotprovider.Call{Op: "health", Resource: sl.Pool, Slot: sl.ID, Env: sl.Env}
		at := sl.UpdatedAt
		v, done := c.providerResult(key, p.Timeout.Or(config.DefaultProviderTimeout), func(ctx context.Context) any {
			return healthResult{err: sp.Call(ctx, p, call), at: at}
		})
		if !done {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		res, _ := v.(healthResult)
		if !res.at.Equal(sl.UpdatedAt) {
			continue // the slot changed under the check; check it again later
		}
		sp.Checked(sl)
		if res.err == nil {
			continue
		}
		c.d.Log.WarnContext(ctx, "resource health check failed: slot gone", "resource", sl.Pool, "slot", sl.ID, "err", res.err)
		if _, _, serr := c.d.Store.Slot(ctx, "", domain.SlotEvent{Op: domain.SlotHealth, Pool: sl.Pool, ID: sl.ID}); serr != nil {
			c.d.Log.ErrorContext(ctx, "record slot health", "resource", sl.Pool, "slot", sl.ID, "err", serr)
		}
	}
}

// SlotEnv is the env of the slots t's claim holds, sorted, as KEY=value.
func (c *Service) SlotEnv(ctx context.Context, t domain.Ticket) []string {
	rep, err := c.d.Store.Resources(ctx, "")
	if err != nil {
		return nil
	}
	return slotprovider.Env(rep, t)
}

// providerResource checks name is a provider resource in the live config.
func (c *Service) providerResource(name string) error {
	r, ok := c.d.Config().Resources[name]
	if !ok || r.Provider == nil {
		return fmt.Errorf("%w: %q is not a resource with a provider", domain.ErrInvalid, name)
	}
	return nil
}

// AddSlot registers a slot only for a configured provider resource.
func (c *Service) AddSlot(ctx context.Context, actor string, p rpc.SlotParams) (domain.Slot, error) {
	if err := c.providerResource(p.Resource); err != nil {
		return domain.Slot{}, err
	}
	sl, _, err := c.d.Store.Slot(ctx, actor, domain.SlotEvent{Op: domain.SlotAdd, Pool: p.Resource, ID: p.Slot, Env: p.Env})
	return sl, err
}

// RemoveSlot retires a provider slot, deferring removal while held.
func (c *Service) RemoveSlot(ctx context.Context, actor string, p rpc.SlotParams) (domain.Slot, error) {
	sl, _, err := c.d.Store.Slot(ctx, actor, domain.SlotEvent{Op: domain.SlotRemove, Pool: p.Resource, ID: p.Slot})
	return sl, err
}

// Unhealthy fails the slot and reconciles any step the store requeued.
func (c *Service) Unhealthy(ctx context.Context, actor string, p rpc.SlotParams) (rpc.SlotResult, error) {
	reason := p.Reason
	if reason == "" {
		reason = "reported by provider"
	}
	sl, reopened, err := c.d.Store.Slot(ctx, actor, domain.SlotEvent{Op: domain.SlotUnhealthy, Pool: p.Resource, ID: p.Slot, Reason: reason})
	if err != nil {
		return rpc.SlotResult{}, err
	}
	if reopened != "" {
		c.d.Log.InfoContext(ctx, "resource unhealthy: claim requeued", "resource", p.Resource, "slot", p.Slot, "ticket", reopened)
		// The holder's session must stop working the requeued ticket.
		cfg := c.d.Config()
		if t, err := c.d.Store.Get(ctx, reopened); err == nil {
			c.d.StepEvent(ctx, cfg, t)
		}
	}
	return rpc.SlotResult{Slot: sl, Requeued: reopened}, nil
}

// Resources lists slots and usage across resource pools.
func (c *Service) Resources(ctx context.Context) (rpc.ResourceListResult, error) {
	rep, err := c.d.Store.Resources(ctx, "")
	if err != nil {
		return rpc.ResourceListResult{}, err
	}
	return rpc.ResourceListResult{Slots: rep.Slots, Use: rep.Use}, nil
}
