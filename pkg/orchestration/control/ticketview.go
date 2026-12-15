package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketview"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) views() *ticketview.View {
	return &ticketview.View{Store: c.store, Config: c.config, Now: c.now, Busy: c.sessionBusy, Log: c.log}
}

func (c *Controller) viewScope(sc scope) ticketview.Scope {
	return ticketview.Scope{Admin: sc.admin, Project: sc.project, Current: func(ctx context.Context, id string) (string, error) { return c.current(ctx, sc, id) }}
}

func (c *Controller) ticketGraph(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.views().Graph(ctx, c.viewScope(sc), p)
}

func (c *Controller) ticketTimeline(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.views().Timeline(ctx, c.viewScope(sc), p)
}

func (c *Controller) trace(ctx context.Context, sc scope, p rpc.TraceParams) (any, error) {
	return c.views().Trace(ctx, c.viewScope(sc), p)
}

func (c *Controller) runLinks(ctx context.Context, run domain.Ticket, steps []domain.Ticket) ([]string, string, error) {
	return c.views().RunLinks(ctx, run, steps)
}

// sessionBusy reports whether the controller runs a turn on the session now.
func (c *Controller) sessionBusy(id string) bool {
	c.mu.Lock()
	r := c.runners[id]
	c.mu.Unlock()
	return r != nil && r.turning.Load()
}
