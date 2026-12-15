package controlapi

import (
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// DefaultEventBuffer is the per-subscriber event buffer.
const DefaultEventBuffer = eventstream.DefaultEventBuffer

// EventsSubscribe streams change events as events.event notifications
// until the caller hangs up, the controller stops or the caller lags.
func (c *Service) EventsSubscribe(ctx context.Context, sc rpc.Whoami, p rpc.EventsSubscribeParams, emit func(rpc.Event) error) (any, error) {
	if err := RequireAdmin(sc, "events subscribe"); err != nil {
		return nil, err
	}
	if emit == nil {
		return nil, fmt.Errorf("%w: subscribe needs a socket connection", domain.ErrInvalid)
	}
	return c.Events.Subscribe(ctx, c.Store, p, emit)
}
