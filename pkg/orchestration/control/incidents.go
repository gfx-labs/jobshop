package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) reportIncidents(ctx context.Context, sc scope, p rpc.IncidentsParams) (any, error) {
	if err := c.requireGrant(sc, "report-incidents", "report incidents"); err != nil {
		return nil, err
	}
	return c.incidents.Report(ctx, c.store, c.now(), p.Since, resolutionCrashed, resolutionStuck)
}
