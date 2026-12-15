package control

import (
	"cmp"
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const resolutionDrained = "drained"

// drainPools marks pools drained: desired becomes 0, the supervisor starts
// no sessions for them and their sessions claim no new tickets, ending once
// they hold nothing. The state is saved in scale.json, so it survives a
// controller restart (#281).
func (c *Controller) drainPools(ctx context.Context, sc scope, p rpc.DrainParams) (any, error) {
	if err := c.requireGrant(sc, "drain", "drain"); err != nil {
		return nil, err
	}
	if p.Pool != "" {
		if _, ok := c.config().Pools[p.Pool]; !ok {
			return nil, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
		}
	}
	out, err := c.sched.SetDrain(p.Pool, !p.Undrain, c.saveScale)
	if err != nil {
		return nil, fmt.Errorf("save %s: %w", scaleFile, err)
	}
	c.log.InfoContext(ctx, "drain changed", "pool", cmp.Or(p.Pool, scaleplan.DrainAll), "undrain", p.Undrain, "drained", out)
	return rpc.DrainResult{Drained: out}, nil
}
