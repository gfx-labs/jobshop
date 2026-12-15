package poolservice

import (
	"cmp"
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Drain marks pools drained: desired becomes 0, the supervisor starts
// no sessions for them and their sessions claim no new tickets, ending once
// they hold nothing. The state is saved in scale.json, so it survives a
// controller restart (#281).
func (c *Service) Drain(ctx context.Context, p rpc.DrainParams) (rpc.DrainResult, error) {
	if p.Pool != "" {
		if _, ok := c.d.Config().Pools[p.Pool]; !ok {
			return rpc.DrainResult{}, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
		}
	}
	out, err := c.d.Scheduler.SetDrain(p.Pool, !p.Undrain, c.saveScale)
	if err != nil {
		return rpc.DrainResult{}, fmt.Errorf("save %s: %w", scaleFile, err)
	}
	c.d.Log.InfoContext(ctx, "drain changed", "pool", cmp.Or(p.Pool, scaleplan.DrainAll), "undrain", p.Undrain, "drained", out)
	return rpc.DrainResult{Drained: out}, nil
}
