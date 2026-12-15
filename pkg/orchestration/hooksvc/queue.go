package hooksvc

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
)

// EnqueueEvents runs before acknowledging ingress. Re-delivery is harmless.
func (s *Service) EnqueueEvents(ctx context.Context, items []domain.InboxItem) error {
	lc := s.CurrentHooks()
	for _, it := range items {
		ev := triggers.EventOf(it)
		for _, name := range slices.Sorted(maps.Keys(lc.Config.Triggers)) {
			tr := lc.Config.Triggers[name]
			if tr.Handler == "" || !triggers.On(tr, ev) {
				continue
			}
			program := lc.Programs[tr.Handler]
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
			if err := s.Put(ctx, "event/"+name+"/"+it.Source+"/"+it.DeliveryID, hooks.Invocation{Trigger: name, Entry: tr.Handler, Digest: program.Digest(), Event: event, Args: tr.Args}); err != nil {
				return err
			}
		}
	}
	s.Kick()
	return nil
}

// EnqueueRuns offers callbacks due on open workflows before each drain step.
func (s *Service) EnqueueRuns(ctx context.Context) error {
	return hooks.EnqueueRuns(ctx, s.tickets.List, s.Put)
}

// Kick starts the bounded hook drain (hooks.Worker) without tickMu,
// runMu or the controller mu.
func (s *Service) Kick() { s.worker.Kick() }
