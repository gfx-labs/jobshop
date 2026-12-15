package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// The queue coordinates admission and dispatch (#442). The controller
// holds the leases, writes delivery keys and acknowledges delivered rows.
const (
	dispatchHolder = "dispatch"
	dispatchLease  = 5 * time.Minute
	// dispatchKeyOp is the write key op that makes a comment delivery
	// happen once per delivery id, even if a lease expires mid-hand-off.
	dispatchKeyOp = "inbox.dispatch"
)

func (c *Controller) ingestPass(ctx context.Context) {
	c.queue().IngestPass(ctx, queue.Pass{
		Config: c.config, ReleaseAnswered: c.releaseAnswered, AdmitNext: c.admitNext,
		Dispatch: func(ctx context.Context) (int, error) { return c.dispatchAll(ctx, dispatchHolder) },
	})
}

func (c *Controller) dispatchAll(ctx context.Context, holder string) (int, error) {
	return c.queue().DispatchAll(ctx, holder, queue.Dispatch{
		Claim: func(ctx context.Context, holder string) (domain.InboxItem, error) {
			return ingest.InboxClaim(ctx, c.store, []string{domain.InboxAdmitted}, holder, dispatchLease)
		},
		EnqueueHooks: c.enqueueHookEvents,
		Done:         c.done,
		Events:       func(rows []domain.InboxItem) { c.triggerEngine().Events(rows) },
		Activity:     c.dispatchActivity,
		Comments:     c.dispatchComments,
	})
}

// done marks rows dispatched. A lost lease is logged: the row is then
// claimed again, and the consumers are idempotent.
func (c *Controller) done(ctx context.Context, holder string, rows []domain.InboxItem) {
	for _, it := range rows {
		if _, err := ingest.InboxSetState(ctx, c.store, it.ID, holder, store.InboxUpdate{State: domain.InboxDispatched}); err != nil {
			c.log.WarnContext(ctx, "dispatch: mark dispatched", "delivery", it.DeliveryID, "err", err)
		}
	}
}

// dispatchComments delivers admitted poller comments, grouped by thread
// so a thread's news arrives as one message, as the poller used to send.
func (c *Controller) dispatchComments(ctx context.Context, holder string, rows []domain.InboxItem) {
	cfg := c.config()
	if cfg.Subscriptions == nil {
		c.done(ctx, holder, rows)
		return
	}
	now := c.now()
	window := config.Duration(cfg.Subscriptions.ResumeWindow, threads.DefaultResume)
	engine := c.threadEngine()
	_, byThread, _, err := engine.Followers(ctx, window, now)
	if err != nil {
		c.log.WarnContext(ctx, "dispatch: followers", "err", err)
		return // leases expire; retried
	}
	groups, skip := queue.GroupComments(rows, byThread, engine.Ignored, func(key, delivery string) (bool, error) {
		wk, err := writekey.Claim(ctx, c.store, key, dispatchKeyOp, holder)
		if err != nil {
			c.log.WarnContext(ctx, "dispatch: write key", "delivery", delivery, "err", err)
			return false, err
		}
		return wk.Done, nil
	})
	c.done(ctx, holder, skip)
	for _, g := range groups {
		k := g.ThreadKey
		if err := c.deliverThread(ctx, g.Thread, g.Comments, byThread[k], now, window); err != nil {
			c.log.WarnContext(ctx, "subscriptions: deliver", "thread", k, "err", err)
			continue // leases expire; retried
		}
		for _, key := range g.Keys {
			if _, err := writekey.Finish(ctx, c.store, key, "delivered"); err != nil {
				c.log.WarnContext(ctx, "dispatch: finish write key", "key", key, "err", err)
			}
		}
		c.done(ctx, holder, g.Rows)
	}
}

// dispatchActivity adds admitted activity items to the feed and checks
// merges for reverts.
func (c *Controller) dispatchActivity(ctx context.Context, rows []domain.InboxItem) {
	if c.config().Activity != nil {
		c.activitySvc().Admit(ctx, queue.AdmittedActivity(rows))
	}
}

// ingestDispatchMethod dispatches admitted rows for `jobshop ingest work
// --dispatch` (#633). The rows are claimed under the worker's own holder,
// so its leases fence it against the controller and other workers like
// any dispatcher; the dispatch/<row id> write key keeps a row whose lease
// expired mid-hand-off from being delivered twice.
func (c *Controller) ingestDispatchMethod(ctx context.Context, sc scope, p rpc.IngestClaimParams) (any, error) {
	if err := requireAdmin(sc, "ingest dispatch"); err != nil {
		return nil, err
	}
	if err := rpc.ValidWorker(p.Worker); err != nil {
		return nil, err
	}
	c.queue().Beat(p, false, false)
	n, err := c.dispatchAll(ctx, queue.WorkerPrefix+p.Worker)
	if err != nil {
		return nil, err
	}
	return rpc.IngestDispatchResult{Dispatched: n}, nil
}
