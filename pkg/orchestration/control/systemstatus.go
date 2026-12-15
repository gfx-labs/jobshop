package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) finishTick(start time.Time) {
	status, first := c.ticks.Finish(c.now(), start)
	if first != nil {
		c.log.Info("first ticks", first...)
	}
	if c.events != nil {
		c.events.Publish([]rpc.Event{{Kind: rpc.EventKindSystem, System: &status, Time: status.LastTick}})
	}
}

// systemStatus answers any caller, admin socket or session of any project
// (#1292). rpc.SystemStatus holds only timings, counts and the names of
// the fixed tick steps: no paths, tickets or tokens. A field that carries
// anything else must be left out for a caller without the pool-list grant.
func (c *Controller) systemStatus(_ context.Context, _ scope, _ struct{}) (any, error) {
	return c.ticks.Snapshot(), nil
}
