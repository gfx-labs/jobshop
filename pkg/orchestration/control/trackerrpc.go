package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) activityList(ctx context.Context, sc scope, p rpc.ActivityListParams) (any, error) {
	if err := c.requireGrant(sc, "activity", "activity list"); err != nil {
		return nil, err
	}
	return c.tracker().ActivityList(ctx, p)
}

func (c *Controller) activityRecord(_ context.Context, sc scope, p rpc.ActivityRecordParams) (any, error) {
	actor := sc.session
	if actor == "" {
		actor = sc.actor
	}
	return c.tracker().ActivityRecord(actor, p)
}

func (c *Controller) identityList(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "identity list"); err != nil {
		return nil, err
	}
	return c.tracker().IdentityList(), nil
}

func (c *Controller) identityCheck(ctx context.Context, sc scope, p rpc.IdentityParams) (any, error) {
	if err := requireAdmin(sc, "identity check"); err != nil {
		return nil, err
	}
	return c.tracker().IdentityCheck(ctx, p)
}

func (c *Controller) identityToken(ctx context.Context, sc scope, p rpc.IdentityParams) (any, error) {
	return c.tracker().IdentityToken(ctx, tracker.Caller{Admin: sc.admin, Actor: sc.actor, Project: sc.project, Pool: sc.pool}, p)
}

func (c *Controller) linearIntakeRPC(_ context.Context, _ scope, p rpc.LinearIntakeParams) (any, error) {
	return c.tracker().LinearIntake(p)
}

func (c *Controller) linearTeamsRPC(_ context.Context, _ scope, _ struct{}) (any, error) {
	return c.tracker().LinearTeams(), nil
}

func (c *Controller) subscribe(ctx context.Context, sc scope, p rpc.SubscribeParams) (any, error) {
	return c.tracker().Subscribe(ctx, p, func(ctx context.Context, id string) (domain.Ticket, error) { return c.currentTicket(ctx, sc, id) })
}
