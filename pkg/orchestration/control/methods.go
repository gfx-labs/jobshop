package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/controlapi"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (sc scope) identity() rpc.Whoami {
	return rpc.Whoami{Actor: sc.actor, Admin: sc.admin, Session: sc.session, Project: sc.project, Pool: sc.pool}
}

func forbidden(format string, args ...any) error { return controlapi.Forbidden(format, args...) }
func requireAdmin(sc scope, what string) error   { return controlapi.RequireAdmin(sc.identity(), what) }

func (c *Controller) requireGrant(sc scope, method, what string) error {
	return c.api().RequireGrant(sc.identity(), method, what)
}

func (c *Controller) project(sc scope, asked string) (string, error) {
	return c.api().Project(sc.identity(), asked)
}

func (c *Controller) current(ctx context.Context, sc scope, id string) (string, error) {
	return c.passAPI().Current(ctx, sc.identity(), id)
}

func (c *Controller) currentTicket(ctx context.Context, sc scope, id string) (domain.Ticket, error) {
	return c.passAPI().CurrentTicket(ctx, sc.identity(), id)
}

func (c *Controller) heldClaim(ctx context.Context, sc scope, id string) (store.Claim, error) {
	return c.passAPI().HeldClaim(ctx, sc.identity(), id)
}

func (c *Controller) closeTicketIn(ctx context.Context, cfg *config.Config, sc scope, p rpc.CloseParams) (any, error) {
	return c.passAPI().CloseTicketIn(ctx, cfg, sc.identity(), p)
}

func (c *Controller) countClose(ctx context.Context, t domain.Ticket) {
	c.passAPI().CountClose(ctx, t)
}

func (c *Controller) sessionInfo(ctx context.Context, id string) (rpc.SessionInfo, error) {
	return c.api().SessionInfo(ctx, id)
}

func (c *Controller) list(ctx context.Context, sc scope, p rpc.ListParams) (any, error) {
	return c.api().List(ctx, sc.identity(), p)
}

func (c *Controller) closeTicket(ctx context.Context, sc scope, p rpc.CloseParams) (any, error) {
	return c.api().CloseTicket(ctx, sc.identity(), p)
}

func (c *Controller) comment(ctx context.Context, sc scope, p rpc.CommentParams) (any, error) {
	return c.api().Comment(ctx, sc.identity(), p)
}

func (c *Controller) claim(ctx context.Context, sc scope, p rpc.ClaimParams) (any, error) {
	return c.api().Claim(ctx, sc.identity(), p)
}

func (c *Controller) release(ctx context.Context, sc scope, p rpc.ReleaseParams) (any, error) {
	return c.api().Release(ctx, sc.identity(), p)
}

func (c *Controller) sessionList(ctx context.Context, sc scope, p rpc.SessionListParams) (any, error) {
	return c.api().SessionList(ctx, sc.identity(), p)
}

func (c *Controller) statusSummary(ctx context.Context, sc scope, p struct{}) (any, error) {
	return c.api().StatusSummary(ctx, sc.identity(), p)
}

func (c *Controller) ticketGraph(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.api().TicketGraph(ctx, sc.identity(), p)
}

func (c *Controller) ticketTimeline(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.api().TicketTimeline(ctx, sc.identity(), p)
}

func (c *Controller) runLinks(ctx context.Context, run domain.Ticket, steps []domain.Ticket) ([]string, string, error) {
	return c.api().RunLinks(ctx, run, steps)
}

func (c *Controller) finishTick(start time.Time) { c.passAPI().FinishTick(start) }

// DefaultEventBuffer is the per-subscriber event buffer.
const (
	DefaultEventBuffer = controlapi.DefaultEventBuffer
	maxDeskExecOutput  = controlapi.MaxDeskExecOutput
)

func (c *Controller) eventsSubscribe(ctx context.Context, sc scope, p rpc.EventsSubscribeParams) (any, error) {
	var emit func(rpc.Event) error
	if sc.peer != nil && sc.peer.conn != nil {
		emit = func(ev rpc.Event) error { return sc.peer.conn.SendNotification(ctx, rpc.NotifyEvent, ev) }
	}
	return c.api().EventsSubscribe(ctx, sc.identity(), p, emit)
}
