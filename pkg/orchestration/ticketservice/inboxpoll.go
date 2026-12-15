package ticketservice

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Pollers only write the inbox (#335, #442). Each find gets a stable
// synthetic delivery id and, for comments, the natural key the drain gives
// the webhook copy. The dispatcher (dispatch.go) delivers admitted rows.

// InboxComment records a subscription poller comment. A webhook copy
// already stored under the same natural key is not dispatched (the
// dispatcher only delivers poller rows), so the poller then stores its
// own row without the natural key.
func (s *Service) InboxComment(ctx context.Context, th threads.Thread, cm threads.Comment) error {
	it, err := queue.PolledComment(s.Clock.Now(), th, cm)
	if err != nil {
		return err
	}
	return s.Queue.PutPolled(ctx, it)
}

// InboxActivity submits polled activity to the same admission path as webhooks.
func (s *Service) InboxActivity(ctx context.Context, items []rpc.ActivityItem) {
	if len(items) == 0 {
		return
	}
	its := queue.PolledActivity(items, s.Clock.Now)
	if err := s.Queue.PutBatch(ctx, its); err != nil {
		s.Log.WarnContext(ctx, "inbox: activity write", "items", len(its), "err", err)
	}
}
