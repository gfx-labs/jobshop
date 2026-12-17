package control

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type slotHost struct{ c *Controller }

func (h slotHost) Now() time.Time           { return h.c.now() }
func (h slotHost) Go(f func())              { h.c.wg.Go(f) }
func (h slotHost) Context() context.Context { return h.c.ctx }
func (h slotHost) Dir() string              { return h.c.root.Dir }
func (h slotHost) Env() []string            { return session.InheritedEnv() }

func (h slotHost) Resources(ctx context.Context, pool string) (domain.ResourceReport, error) {
	return h.c.store.Resources(ctx, pool)
}

// providerPass is one supervisor pass over provider resources.
func (c *Controller) providerPass(ctx context.Context, cfg *config.Config) {
	if len(cfg.ResourceProviders()) == 0 {
		return
	}
	c.resetSlots(ctx, cfg)
	c.checkSlots(ctx, cfg)
	c.slots().Pass(ctx, cfg)
	// A slot can turn ready here, which readies the tickets waiting on
	// it. No ticket write says so, so wake the idle runners (JOB-197).
	c.sched.WakeAllPools()
}

// resetSlots asks the provider to reset each slot whose claim ended,
// once: ok -> ready, failure -> gone. The call runs outside the tick
// (JOB-103), one per slot; the pass that finds it finished records it,
// so a slot is never reset twice. Providers bound calls with timeout.
func (c *Controller) resetSlots(ctx context.Context, cfg *config.Config) {
	rel, err := c.store.ReleaseSlots(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.log.ErrorContext(ctx, "release slots", "err", err)
		}
		return
	}
	sp := c.slots()
	for _, sl := range rel {
		r, ok := cfg.Resources[sl.Pool]
		if !ok || r.Provider == nil || sl.Removing {
			// No provider any more, or removed while held: nothing to
			// reset. SlotReset deletes a removing slot.
			_, _, _ = c.store.Slot(ctx, "", domain.SlotEvent{Op: domain.SlotReset, Pool: sl.Pool, ID: sl.ID, OK: !ok || r.Provider == nil})
			continue
		}
		p := r.Provider
		key := "slot\x00" + sl.Pool + "\x00" + sl.ID
		call := slotprovider.Call{Op: "reset", Resource: sl.Pool, Slot: sl.ID, Env: sl.Env}
		v, done := c.providerResult(key, p.Timeout.Or(config.DefaultProviderTimeout), func(ctx context.Context) any {
			return sp.Call(ctx, p, call)
		})
		if !done {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		err, _ := v.(error)
		if err != nil {
			c.log.WarnContext(ctx, "resource reset failed: slot gone", "resource", sl.Pool, "slot", sl.ID, "err", err)
		}
		if _, _, serr := c.store.Slot(ctx, "", domain.SlotEvent{Op: domain.SlotReset, Pool: sl.Pool, ID: sl.ID, OK: err == nil}); serr != nil {
			c.log.ErrorContext(ctx, "record slot reset", "resource", sl.Pool, "slot", sl.ID, "err", serr)
		}
	}
}

// providerResult also picks up inline results on this pass. A running call
// keeps its key until a later pass consumes its result.
func (c *Controller) providerResult(key string, timeout time.Duration, call func(context.Context) any) (any, bool) {
	calls := c.offCalls()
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
func (c *Controller) checkSlots(ctx context.Context, cfg *config.Config) {
	rep, err := c.store.Resources(ctx, "")
	if err != nil {
		if ctx.Err() == nil {
			c.log.ErrorContext(ctx, "read slots for health checks", "err", err)
		}
		return
	}
	sp := c.slots()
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
		c.log.WarnContext(ctx, "resource health check failed: slot gone", "resource", sl.Pool, "slot", sl.ID, "err", res.err)
		if _, _, serr := c.store.Slot(ctx, "", domain.SlotEvent{Op: domain.SlotHealth, Pool: sl.Pool, ID: sl.ID}); serr != nil {
			c.log.ErrorContext(ctx, "record slot health", "resource", sl.Pool, "slot", sl.ID, "err", serr)
		}
	}
}

// slotEnv is the env of the slots t's claim holds, sorted, as KEY=value.
func (c *Controller) slotEnv(ctx context.Context, t domain.Ticket) []string {
	rep, err := c.store.Resources(ctx, "")
	if err != nil {
		return nil
	}
	return slotprovider.Env(rep, t)
}

// providerResource checks name is a provider resource in the live config.
func (c *Controller) providerResource(name string) error {
	r, ok := c.config().Resources[name]
	if !ok || r.Provider == nil {
		return fmt.Errorf("%w: %q is not a resource with a provider", domain.ErrInvalid, name)
	}
	return nil
}

// resourceAdd registers a slot only for a configured provider resource.
func (c *Controller) resourceAdd(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceAdd, "resource add"); err != nil {
		return nil, err
	}
	if err := c.providerResource(p.Resource); err != nil {
		return domain.Slot{}, err
	}
	sl, _, err := c.store.Slot(ctx, sc.actor, domain.SlotEvent{Op: domain.SlotAdd, Pool: p.Resource, ID: p.Slot, Env: p.Env})
	return sl, err
}

// resourceRemove retires a provider slot, deferring removal while held.
func (c *Controller) resourceRemove(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceRemove, "resource remove"); err != nil {
		return nil, err
	}
	sl, _, err := c.store.Slot(ctx, sc.actor, domain.SlotEvent{Op: domain.SlotRemove, Pool: p.Resource, ID: p.Slot})
	return sl, err
}

// resourceUnhealthy fails the slot and reconciles any step the store requeued.
func (c *Controller) resourceUnhealthy(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceUnhealthy, "resource unhealthy"); err != nil {
		return nil, err
	}
	reason := p.Reason
	if reason == "" {
		reason = "reported by provider"
	}
	sl, reopened, err := c.store.Slot(ctx, sc.actor, domain.SlotEvent{Op: domain.SlotUnhealthy, Pool: p.Resource, ID: p.Slot, Reason: reason})
	if err != nil {
		return rpc.SlotResult{}, err
	}
	if reopened != "" {
		c.log.InfoContext(ctx, "resource unhealthy: claim requeued", "resource", p.Resource, "slot", p.Slot, "ticket", reopened)
		// The holder's session must stop working the requeued ticket.
		cfg := c.config()
		if t, err := c.store.Get(ctx, reopened); err == nil {
			c.stepEvent(ctx, cfg, t)
		}
	}
	return rpc.SlotResult{Slot: sl, Requeued: reopened}, nil
}

// resourceList lists slots and usage across resource pools.
func (c *Controller) resourceList(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceList, "resource list"); err != nil {
		return nil, err
	}
	rep, err := c.store.Resources(ctx, "")
	if err != nil {
		return rpc.ResourceListResult{}, err
	}
	return rpc.ResourceListResult{Slots: rep.Slots, Use: rep.Use}, nil
}

// resourceWaitSince is when t started waiting: its last activity, or
// when its last blocker closed, whichever is later (#408).
func (c *Controller) resourceWaitSince(ctx context.Context, t domain.Ticket) (time.Time, error) {
	last, err := triggers.LastActivity(ctx, c.store, t)
	if err != nil {
		return last, err
	}
	return triggers.LastUnblocked(ctx, c.store, t, last)
}

// waitText is how run show and findings describe a wait.
func waitText(w domain.ResourceWait) string {
	return fmt.Sprintf("waiting on %s, %d ahead (%d/%d held)", w.Key, w.Ahead, w.Held, w.Capacity)
}

// signalResourceWait reports tickets held back by a full resource for at
// least after. They are outside the ready frontier, so ready_unclaimed
// does not see them (#408).
func (c *Controller) signalResourceWait(ctx context.Context, now time.Time, after time.Duration) ([]triggers.Finding, error) {
	rep, err := c.store.Resources(ctx, "")
	if err != nil {
		return nil, err
	}
	var out []triggers.Finding
	for _, w := range rep.Waits {
		t, err := c.store.Get(ctx, w.Ticket)
		if err != nil {
			return nil, err
		}
		since, err := c.resourceWaitSince(ctx, t)
		if err != nil {
			return nil, err
		}
		if now.Sub(since) >= after {
			out = append(out, triggers.Finding{Signal: config.SignalResourceWait, Subject: t.ID, Detail: fmt.Sprintf("%s for %s", waitText(w), triggers.Ago(now, since))})
		}
	}
	return out, nil
}

// resourceAttention lists resource waits longer than
// attention.resource_wait (#408). Off when unset.
func (c *Controller) resourceAttention(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	after := config.Duration(cfg.Attention.ResourceWait, 0)
	if after == 0 {
		return nil, nil
	}
	rep, err := c.store.Resources(ctx, "")
	if err != nil {
		return nil, err
	}
	now := c.now()
	var out []rpc.AttentionItem
	for _, w := range rep.Waits {
		t, err := c.store.Get(ctx, w.Ticket)
		if err != nil {
			return nil, err
		}
		since, err := c.resourceWaitSince(ctx, t)
		if err != nil {
			return nil, err
		}
		if now.Sub(since) < after {
			continue
		}
		it := attention.TicketItem(rpc.AttentionResource, t)
		it.Title = t.Title + ": " + waitText(w)
		it.Since = since
		out = append(out, it)
	}
	return out, nil
}

// runWaits are the resource waits of a run's steps.
func (c *Controller) runWaits(ctx context.Context, steps []domain.Ticket) ([]domain.ResourceWait, error) {
	mine := map[string]bool{}
	for _, s := range steps {
		if s.Status == domain.StatusOpen {
			mine[s.ID] = true
		}
	}
	if len(mine) == 0 {
		return nil, nil
	}
	rep, err := c.store.Resources(ctx, "")
	if err != nil {
		return nil, err
	}
	var out []domain.ResourceWait
	for _, w := range rep.Waits {
		if mine[w.Ticket] {
			out = append(out, w)
		}
	}
	return out, nil
}

// Placement (#409, docs/notes/409-step-placement.md). A step with
// placement options starts on its top option. placeSteps runs every
// tick: once the step could start and prefer_for has passed, it moves the
// open, unclaimed step to the highest-weight option whose resource slots
// are free, back up when a higher one frees first.

// resolvePlacement fills a step's placement from run vars.
func resolvePlacement(cfg *config.Config, w *config.Workflow, p *config.Placement, vars map[string]any) (*domain.StepPlacement, error) {
	return cfg.ResolvePlacement(w, p, vars)
}

// placeSteps re-places open steps with placement options.
func (c *Controller) placeSteps(ctx context.Context, cfg *config.Config) {
	steps, err := c.store.List(ctx, store.Filter{Kind: domain.KindStep, Status: domain.StatusOpen, Limit: store.DefaultLimit})
	if err != nil {
		return
	}
	var free func(key string) bool
	for _, t := range steps {
		if t.Holder != "" {
			continue
		}
		sf, err := domain.DecodeFields[domain.StepFields](t)
		if err != nil || sf.Placement == nil || len(sf.Placement.Options) < 2 {
			continue
		}
		if free == nil {
			if free, err = c.slotsFree(ctx, cfg); err != nil {
				return
			}
		}
		if err := c.placeStep(ctx, t, sf, free); err != nil {
			c.log.WarnContext(ctx, "placement", "step", t.ID, "err", err)
		}
	}
}

// slotsFree returns whether a resource key has a free slot now.
func (c *Controller) slotsFree(ctx context.Context, cfg *config.Config) (func(string) bool, error) {
	rep, err := c.store.Resources(ctx, "")
	if err != nil {
		return nil, err
	}
	caps := map[string]int{}
	for name, n := range cfg.ResourceCaps() {
		caps[name] = n
	}
	held := map[string]int{}
	for _, u := range rep.Use {
		held[u.Key] = u.Held
	}
	return func(key string) bool {
		n, ok := caps[key]
		if !ok {
			n, ok = caps[domain.ResourceName(key)]
		}
		return !ok || held[key] < n
	}, nil
}

func (c *Controller) placeStep(ctx context.Context, t domain.Ticket, sf domain.StepFields, free func(string) bool) error {
	now := c.now()
	p := sf.Placement
	if !t.DeferUntil.IsZero() && t.DeferUntil.After(now) {
		return nil
	}
	if p.Since.IsZero() {
		blocked, err := c.stepBlocked(ctx, t)
		if err != nil || blocked {
			return err
		}
		p.Since = now.UTC().Round(0)
	}
	target := 0
	if now.Sub(p.Since) >= time.Duration(p.PreferMS)*time.Millisecond {
		target = p.Chosen // none feasible: stay where it waits
		for i, o := range p.Options {
			if allFree(o.Resources, free) {
				target = i
				break
			}
		}
	}
	from := p.Chosen
	p.Chosen = target
	sf.Resources = p.Options[target].Resources
	b, err := json.Marshal(sf)
	if err != nil {
		return err
	}
	if string(b) == string(t.Fields) {
		return nil
	}
	u := store.Update{Fields: b, IfRevision: t.Revision}
	if target != from {
		pool := p.Options[target].Pool
		u.Pool = &pool
	}
	if _, err := c.store.Update(ctx, "controller", t.ID, u); err != nil {
		return err
	}
	if target != from {
		c.log.InfoContext(ctx, "step placed", "step", t.ID, "pool", p.Options[target].Pool, "fallback", target > 0)
		_, _ = store.AddComment(ctx, c.store, "controller", t.ID, fmt.Sprintf("Placement: moved to pool %s (option %d of %d, weight %d).",
			p.Options[target].Pool, target+1, len(p.Options), p.Options[target].Weight))
	}
	return nil
}

func allFree(keys []string, free func(string) bool) bool {
	for _, k := range keys {
		if !free(k) {
			return false
		}
	}
	return true
}

// stepBlocked reports whether a blocker of t is unfinished.
func (c *Controller) stepBlocked(ctx context.Context, t domain.Ticket) (bool, error) {
	edges, err := store.Edges(ctx, c.store, t.ID)
	if err != nil {
		return false, err
	}
	for _, e := range edges {
		if e.From != t.ID || (e.Kind != domain.EdgeBlocks && e.Kind != domain.EdgeWaitsFor) {
			continue
		}
		b, err := c.store.Get(ctx, e.To)
		if err != nil {
			return false, err
		}
		if b.Status != domain.StatusClosed || (b.Kind == domain.KindStep && !domain.StepFinished(b)) {
			return true, nil
		}
	}
	return false, nil
}

// escalatePool moves a step to its retry_pool (JOB-59) when it has one
// and is not on it yet. The move is one way: nothing moves a step back,
// so a run never routes down after a failure. A held step is left alone
// (its holder may still be working); the next event after it reopens
// moves it.
func (c *Controller) escalatePool(ctx context.Context, cfg *config.Config, step *domain.Ticket, why string) {
	if step.Kind != domain.KindStep || step.Status == domain.StatusInProgress {
		return
	}
	sf, err := domain.DecodeFields[domain.StepFields](*step)
	if err != nil || sf.RetryPool == "" || step.Pool == sf.RetryPool {
		return
	}
	if _, ok := cfg.Pools[sf.RetryPool]; !ok {
		c.log.WarnContext(ctx, "retry pool not configured", "step", step.ID, "pool", sf.RetryPool)
		return
	}
	from, to := step.Pool, sf.RetryPool
	t, err := c.store.Update(ctx, "controller", step.ID, store.Update{
		Pool:       &to,
		IfRevision: step.Revision,
		Comment:    fmt.Sprintf("Moved from %s to retry pool %s (%s).", from, to, why),
	})
	if err != nil {
		c.log.WarnContext(ctx, "retry pool move", "step", step.ID, "err", err)
		return
	}
	*step = t
	c.log.InfoContext(ctx, "step moved to retry pool", "step", step.ID, "from", from, "to", to)
}

// escalateFailedSteps moves each open step of a run that has failed an
// attempt to its retry pool. Called on every run event, so a failed
// close, a release and an expired lease all land here.
func (c *Controller) escalateFailedSteps(ctx context.Context, cfg *config.Config, steps []domain.Ticket) {
	for i := range steps {
		if attempt := workflow.RetryAttempt(steps[i]); attempt > 0 {
			c.escalatePool(ctx, cfg, &steps[i], fmt.Sprintf("attempt %d failed", attempt))
		}
	}
}
