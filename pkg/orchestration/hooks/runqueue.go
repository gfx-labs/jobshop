package hooks

import (
	"context"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

type listTickets func(context.Context, store.Filter) ([]domain.Ticket, error)

// EnqueueRuns offers due callbacks in run order, reading children in batches.
func EnqueueRuns(ctx context.Context, list listTickets, put func(context.Context, string, Invocation) error) error {
	runs, err := list(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunRunning, Limit: store.NoLimit})
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(runs, 32) {
		if err := enqueueRunHookBatch(ctx, batch, list, put); err != nil {
			return err
		}
	}
	return nil
}

func enqueueRunHookBatch(ctx context.Context, runs []domain.Ticket, list listTickets, put func(context.Context, string, Invocation) error) error {
	type candidate struct {
		run    domain.Ticket
		fields domain.RunFields
	}
	var candidates []candidate
	var ids []string
	var decodeErr error
	for _, run := range runs {
		f, err := domain.DecodeFields[domain.RunFields](run)
		if err != nil {
			decodeErr = err
			break // still offer callbacks that came before the malformed row
		}
		if f.Automation != nil && run.Status != domain.StatusClosed {
			candidates = append(candidates, candidate{run, f})
			ids = append(ids, run.ID)
		}
	}
	byRun := map[string][]domain.Ticket{}
	var batchErr error
	if len(ids) > 1 {
		var children []domain.Ticket
		children, batchErr = list(ctx, store.Filter{ParentIDs: ids, Order: store.OrderIndex, Limit: store.NoLimit})
		for _, child := range children {
			byRun[child.ParentID] = append(byRun[child.ParentID], child)
		}
	}
	for _, item := range candidates {
		run, f := item.run, item.fields
		children := byRun[run.ID]
		if len(ids) == 1 || batchErr != nil {
			// Preserve the point-read fallback and its failure boundary.
			var err error
			children, err = list(ctx, store.Filter{ParentID: run.ID, Order: store.OrderIndex, Limit: store.NoLimit})
			if err != nil {
				return err
			}
		}
		// The hook read set still validates the snapshot at admission and commit.
		// Callback order and journal keys are determined by RunDue as before.
		key, in, due, err := RunDue(run, f, children, domain.MetaString(run.Meta, "automation", "invocation"))
		if err != nil {
			return err
		}
		if due {
			if err := put(ctx, key, in); err != nil {
				return err
			}
		}
	}
	return decodeErr
}
