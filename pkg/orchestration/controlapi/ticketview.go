package controlapi

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketview"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Service) views() *ticketview.View {
	return &ticketview.View{Store: c.Store, Config: c.Config, Now: c.Now, Busy: c.SessionBusy, Current: c.Current, Log: c.Log}
}

// TicketGraph builds a bounded graph around a visible ticket.
func (c *Service) TicketGraph(ctx context.Context, sc rpc.Whoami, p rpc.GraphParams) (any, error) {
	return c.views().Graph(ctx, sc, p)
}

// TicketTimeline renders the graph as ticket state changes and session turns.
func (c *Service) TicketTimeline(ctx context.Context, sc rpc.Whoami, p rpc.GraphParams) (any, error) {
	return c.views().Timeline(ctx, sc, p)
}

func (c *Service) trace(ctx context.Context, sc rpc.Whoami, p rpc.TraceParams) (any, error) {
	return c.views().Trace(ctx, sc, p)
}

// RunLinks collects PR links for a run and its steps.
func (c *Service) RunLinks(ctx context.Context, run domain.Ticket, steps []domain.Ticket) ([]string, string, error) {
	return c.views().RunLinks(ctx, run, steps)
}
