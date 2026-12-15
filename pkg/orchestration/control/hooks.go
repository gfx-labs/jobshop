package control

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
)

// enqueueHookEvents runs before acknowledging ingress. Re-delivery is harmless.
func (c *Controller) enqueueHookEvents(ctx context.Context, items []domain.InboxItem) error {
	lc := c.live.Load()
	for _, it := range items {
		ev := triggers.EventOf(it)
		for _, name := range slices.Sorted(maps.Keys(lc.cfg.Triggers)) {
			tr := lc.cfg.Triggers[name]
			if tr.Handler == "" || !triggers.On(tr, ev) {
				continue
			}
			program := lc.hooks[tr.Handler]
			if program == nil {
				return fmt.Errorf("trigger %s has no loaded hook", name)
			}
			payload := it.Admitted
			if len(payload) == 0 || string(payload) == "null" {
				payload = it.Payload
			}
			var object map[string]any
			if err := hooks.DecodeJSON(payload, &object); err != nil {
				return fmt.Errorf("trigger %s: payload must be a JSON object: %w", name, err)
			}
			event := &hooks.Event{Source: it.Source, Event: it.Kind, Delivery: it.DeliveryID, Repository: it.RepoOrTeam, Trigger: name, Payload: object, Fields: ev.Vars()}
			if err := c.hooks().Put(ctx, "event/"+name+"/"+it.Source+"/"+it.DeliveryID, hooks.Invocation{Trigger: name, Entry: tr.Handler, Digest: program.Digest(), Event: event, Args: tr.Args}); err != nil {
				return err
			}
		}
	}
	c.kickHooks()
	return nil
}

func (c *Controller) enqueueRunHooks(ctx context.Context) error {
	return hooks.EnqueueRuns(ctx, c.store.List, c.hooks().Put)
}

// kickHooks starts the bounded hook drain (hooks.Worker) without tickMu,
// runMu or the controller mu.
func (c *Controller) kickHooks() { c.hookWorker().Kick() }

func (c *Controller) hookWorker() *hooks.Worker {
	c.hookWorkerOnce.Do(func() {
		c.hookDrain = &hooks.Worker{
			Go:      func(f func()) { c.wg.Go(f) },
			Context: func() context.Context { return c.ctx },
			Enqueue: c.enqueueRunHooks,
			Process: func(ctx context.Context) (bool, error) { return c.hooks().Process(ctx) },
			Log:     c.log,
		}
	})
	return c.hookDrain
}
