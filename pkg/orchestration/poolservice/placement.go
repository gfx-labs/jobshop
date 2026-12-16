package poolservice

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Placement (#409, docs/notes/409-step-placement.md). A step with
// placement options starts on its top option. PlaceSteps runs every
// tick: once the step could start and prefer_for has passed, it moves the
// open, unclaimed step to the highest-weight option whose resource slots
// are free, back up when a higher one frees first.

// ResolvePlacement fills a step's placement from run vars.
func ResolvePlacement(cfg *config.Config, w *config.Workflow, p *config.Placement, vars map[string]any) (*domain.StepPlacement, error) {
	opts, err := cfg.ResolvePlacement(w, p, vars)
	if err != nil {
		return nil, err
	}
	sp := &domain.StepPlacement{PreferMS: p.PreferDuration().Milliseconds()}
	for _, o := range opts {
		sp.Options = append(sp.Options, domain.PlacementOption{Pool: o.Pool, Resources: o.Resources, Weight: o.Weight})
	}
	return sp, nil
}

// PlaceSteps re-places open steps with placement options.
func (c *Service) PlaceSteps(ctx context.Context, cfg *config.Config) {
	steps, err := c.d.Store.List(ctx, store.Filter{Kind: domain.KindStep, Status: domain.StatusOpen, Limit: store.DefaultLimit})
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
			c.d.Log.WarnContext(ctx, "placement", "step", t.ID, "err", err)
		}
	}
}

// slotsFree returns whether a resource key has a free slot now.
func (c *Service) slotsFree(ctx context.Context, cfg *config.Config) (func(string) bool, error) {
	rep, err := c.d.Store.Resources(ctx, "")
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

func (c *Service) placeStep(ctx context.Context, t domain.Ticket, sf domain.StepFields, free func(string) bool) error {
	now := c.d.Now()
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
	if _, err := c.d.Store.Update(ctx, "controller", t.ID, u); err != nil {
		return err
	}
	if target != from {
		c.d.Log.InfoContext(ctx, "step placed", "step", t.ID, "pool", p.Options[target].Pool, "fallback", target > 0)
		_, _ = store.AddComment(ctx, c.d.Store, "controller", t.ID, fmt.Sprintf("Placement: moved to pool %s (option %d of %d, weight %d).",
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
func (c *Service) stepBlocked(ctx context.Context, t domain.Ticket) (bool, error) {
	edges, err := store.Edges(ctx, c.d.Store, t.ID)
	if err != nil {
		return false, err
	}
	for _, e := range edges {
		if e.From != t.ID || (e.Kind != domain.EdgeBlocks && e.Kind != domain.EdgeWaitsFor) {
			continue
		}
		b, err := c.d.Store.Get(ctx, e.To)
		if err != nil {
			return false, err
		}
		if b.Status != domain.StatusClosed || (b.Kind == domain.KindStep && !domain.StepFinished(b)) {
			return true, nil
		}
	}
	return false, nil
}
