package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
)

// parkedSession is a suspended single-use session waiting for a ticket.
type parkedSession = scaleplan.Parked

func countedSessions(open []domain.Ticket) int { return scaleplan.Counted(open) }

func (c *Controller) assignDeferred(ctx context.Context, t domain.Ticket, session string) {
	c.sessions().AssignDeferred(ctx, t, session)
}
