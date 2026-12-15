package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) batchStart(ctx context.Context, sc scope, p rpc.BatchStartParams) (any, error) {
	return c.liveRuns().BatchStart(ctx, sc.runScope(), p)
}

func (c *Controller) sweepBatches(ctx context.Context) {
	c.runService().SweepBatches(ctx)
}

func (c *Controller) batchShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	return c.runService().BatchShow(ctx, c.runCaller(sc), p)
}

func (c *Controller) batchList(ctx context.Context, sc scope, p rpc.BatchListParams) (any, error) {
	return c.runService().BatchList(ctx, sc.runScope(), p)
}

func (c *Controller) batchListData(ctx context.Context, sc scope, p rpc.BatchListParams) ([]domain.Ticket, error) {
	return c.runService().BatchList(ctx, sc.runScope(), p)
}
