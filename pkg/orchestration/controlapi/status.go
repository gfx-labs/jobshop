package controlapi

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/status"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// statusTargetsReason is why the targets section is unavailable: a target
// is a label on a GitHub or Linear issue, and no ticket or synced row keeps
// tracker labels, so only a live tracker call could list them (#1435).
const statusTargetsReason = "target labels live on GitHub and Linear issues; jobshop keeps no local copy and this read makes no tracker call"

// StatusSummary is the work summary. It needs the attention grant, as the
// decisions it lists are the attention rows, which span all projects.
// Each read covers all runs at once, so the number of store calls does not
// depend on how many runs, steps or tickets there are.
func (c *Service) StatusSummary(ctx context.Context, sc rpc.Whoami, _ struct{}) (any, error) {
	if err := c.RequireGrant(sc, "attention", "status summary"); err != nil {
		return nil, err
	}
	now := c.Now()
	since := now.Add(-status.Window)
	in := status.Input{Now: now, Targets: status.Targets{Reason: statusTargetsReason}}
	var err error
	if in.Runs, err = c.Store.List(ctx, store.Filter{Kind: domain.KindRun, KeepClosedSince: since, Limit: store.NoLimit}); err != nil {
		return nil, err
	}
	if in.Steps, err = c.Store.List(ctx, store.Filter{Kind: domain.KindStep, KeepClosedSince: since, Limit: store.NoLimit}); err != nil {
		return nil, err
	}
	if in.Tasks, err = c.Store.List(ctx, store.Filter{Kind: domain.KindTask, Since: since, Limit: store.NoLimit}); err != nil {
		return nil, err
	}
	// A comment is never newer than its ticket's last update, so only
	// tickets updated in the window can hold a merge seen in it.
	var ids []string
	for _, ts := range [][]domain.Ticket{in.Steps, in.Tasks} {
		for _, t := range ts {
			if !t.UpdatedAt.Before(since) {
				ids = append(ids, t.ID)
			}
		}
	}
	if in.Comments, err = c.Store.CommentsFor(ctx, ids); err != nil {
		return nil, err
	}
	if in.Blocked, err = c.Store.List(ctx, store.Filter{
		Label: triggers.BlockedLabel, Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress}, Limit: store.NoLimit,
	}); err != nil {
		return nil, err
	}
	if in.Attention, err = attention.BuildRows(ctx, statusAttentionSource{c.AttentionSource()}); err != nil {
		return nil, err
	}
	return status.Build(in), nil
}

// statusAttentionSource is the attention source without the host rows
// (resources, ingest, journal lag, stale tickets, pools, config): the
// summary lists only what a person decides, and those rows cost reads of
// their own.
type statusAttentionSource struct{ attention.Source }

func (statusAttentionSource) Subsystems(context.Context) ([]rpc.AttentionItem, error) {
	return nil, nil
}

func (statusAttentionSource) Stale(context.Context) ([]rpc.AttentionItem, error) { return nil, nil }

func (statusAttentionSource) Health() attention.Health { return attention.Health{} }
