package poolservice

import (
	"context"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// resourceWaitSince is when t started waiting: its last activity, or
// when its last blocker closed, whichever is later (#408).
func (c *Service) resourceWaitSince(ctx context.Context, t domain.Ticket) (time.Time, error) {
	last, err := triggers.LastActivity(ctx, c.d.Store, t)
	if err != nil {
		return last, err
	}
	return triggers.LastUnblocked(ctx, c.d.Store, t, last)
}

// waitText is how run show and findings describe a wait.
func waitText(w domain.ResourceWait) string {
	return fmt.Sprintf("waiting on %s, %d ahead (%d/%d held)", w.Key, w.Ahead, w.Held, w.Capacity)
}

// SignalResourceWait reports tickets held back by a full resource for at
// least after. They are outside the ready frontier, so ready_unclaimed
// does not see them (#408).
func (c *Service) SignalResourceWait(ctx context.Context, now time.Time, after time.Duration) ([]triggers.Finding, error) {
	rep, err := c.d.Store.Resources(ctx, "")
	if err != nil {
		return nil, err
	}
	var out []triggers.Finding
	for _, w := range rep.Waits {
		t, err := c.d.Store.Get(ctx, w.Ticket)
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

// ResourceAttention lists resource waits longer than
// attention.resource_wait (#408). Off when unset.
func (c *Service) ResourceAttention(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	after := config.Duration(cfg.Attention.ResourceWait, 0)
	if after == 0 {
		return nil, nil
	}
	rep, err := c.d.Store.Resources(ctx, "")
	if err != nil {
		return nil, err
	}
	now := c.d.Now()
	var out []rpc.AttentionItem
	for _, w := range rep.Waits {
		t, err := c.d.Store.Get(ctx, w.Ticket)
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

// RunWaits are the resource waits of a run's steps.
func (c *Service) RunWaits(ctx context.Context, steps []domain.Ticket) ([]domain.ResourceWait, error) {
	mine := map[string]bool{}
	for _, s := range steps {
		if s.Status == domain.StatusOpen {
			mine[s.ID] = true
		}
	}
	if len(mine) == 0 {
		return nil, nil
	}
	rep, err := c.d.Store.Resources(ctx, "")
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
