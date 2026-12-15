package controlapi

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// FinishTick publishes the last completed pass to system status subscribers.
func (c Pass) FinishTick(start time.Time) {
	status, first := c.Ticks.Finish(c.Now(), start)
	if first != nil {
		c.Log.Info("first ticks", first...)
	}
	if c.Events != nil {
		c.Events.Publish([]rpc.Event{{Kind: rpc.EventKindSystem, System: &status, Time: status.LastTick}})
	}
}

// systemStatus answers any caller, admin socket or session of any project
// (#1292). rpc.SystemStatus holds only timings, counts and the names of
// the fixed tick steps: no paths, tickets or tokens. A field that carries
// anything else must be left out for a caller without the pool-list grant.
func (c *Service) systemStatus(_ context.Context, _ rpc.Whoami, _ struct{}) (any, error) {
	return c.Ticks.Snapshot(), nil
}
