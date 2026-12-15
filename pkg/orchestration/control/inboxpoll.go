package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Pollers only write the inbox (#335, #442). Each find gets a stable
// synthetic delivery id and, for comments, the natural key the drain gives
// the webhook copy. The dispatcher (dispatch.go) delivers admitted rows.

// inboxComment records a subscription poller comment. A webhook copy
// already stored under the same natural key is not dispatched (the
// dispatcher only delivers poller rows), so the poller then stores its
// own row without the natural key.
func (c *Controller) inboxComment(ctx context.Context, th threads.Thread, cm threads.Comment) error {
	it, err := queue.PolledComment(c.now(), th, cm)
	if err != nil {
		return err
	}
	return c.queue().PutPolled(ctx, it)
}

func (c *Controller) inboxActivity(ctx context.Context, items []rpc.ActivityItem) {
	if len(items) == 0 {
		return
	}
	its := queue.PolledActivity(items, c.now)
	if err := c.queue().PutBatch(ctx, its); err != nil {
		c.log.WarnContext(ctx, "inbox: activity write", "items", len(its), "err", err)
	}
}
