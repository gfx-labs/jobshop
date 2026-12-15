package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// sessionConfigRPC sets or resets a session's option override; the
// runner applies it between turns.
func (c *Controller) sessionConfigRPC(ctx context.Context, sc scope, p rpc.SessionConfigParams) (any, error) {
	if err := c.requireGrant(sc, "session-config", "session config"); err != nil {
		return nil, err
	}
	if _, err := c.openSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	if err := c.sessions().Configure(ctx, sc.actor, p); err != nil {
		return nil, err
	}
	return c.sessionInfo(ctx, p.ID)
}
