package control

import (
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// DefaultEventBuffer is the per-subscriber event buffer.
const DefaultEventBuffer = eventstream.DefaultEventBuffer

// eventsSubscribe streams change events as events.event notifications
// until the caller hangs up, the controller stops or the caller lags.
func (c *Controller) eventsSubscribe(ctx context.Context, sc scope, p rpc.EventsSubscribeParams) (any, error) {
	if err := requireAdmin(sc, "events subscribe"); err != nil {
		return nil, err
	}
	if sc.peer == nil || sc.peer.conn == nil {
		return nil, fmt.Errorf("%w: subscribe needs a socket connection", domain.ErrInvalid)
	}
	return c.events.Subscribe(ctx, c.store, p, func(ev rpc.Event) error { return sc.peer.conn.SendNotification(ctx, rpc.NotifyEvent, ev) })
}
