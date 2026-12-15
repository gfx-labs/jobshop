package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) deskConfig(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "desk config"); err != nil {
		return nil, err
	}
	return c.config().Desk, nil
}

func (c *Controller) deskWork(ctx context.Context, sc scope, p rpc.DeskWorkParams) (any, error) {
	if err := requireAdmin(sc, "desk work"); err != nil {
		return nil, err
	}
	if p.Limit <= 0 || p.Limit > 500 {
		p.Limit = 100
	}
	runs, err := c.runListData(ctx, sc, rpc.RunListParams{State: p.State, Limit: p.Limit})
	if err != nil {
		return nil, err
	}
	batches, err := c.batchListData(ctx, sc, rpc.BatchListParams{Limit: p.Limit})
	if err != nil {
		return nil, err
	}
	w := rpc.Work{Runs: runs, Batches: batches}
	if !p.Detail {
		return w, nil
	}
	w.Detail = map[string]rpc.RunDetail{}
	w.Sessions = map[string]rpc.HolderInfo{}
	// Detail is best effort. Avoid loading waits, links and full histories for cards.
	const maxDetailRuns = 20
	for _, run := range runs[:min(len(runs), maxDetailRuns)] {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var d rpc.RunDetail
		if steps, err := store.Children(ctx, c.store, run.ID); err == nil {
			d.Steps = steps
		}
		if cs, err := store.Comments(ctx, c.store, run.ID); err == nil && len(cs) > 0 {
			d.Comment = &cs[len(cs)-1]
		}
		for _, st := range d.Steps {
			if st.Status == domain.StatusInProgress && st.Holder != "" {
				w.Sessions[st.Holder] = rpc.HolderInfo{ID: st.Holder}
			}
		}
		w.Detail[run.ID] = d
	}
	if len(w.Sessions) > 0 {
		if list, err := c.sessionListData(ctx, sc, rpc.SessionListParams{}); err == nil {
			rpc.FillHolders(w.Sessions, list)
		}
	}
	return w, nil
}
