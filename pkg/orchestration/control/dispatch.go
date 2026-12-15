package control

import (
	"context"
	"errors"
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

// Ingest dispatch (#442, docs/notes/442-ingest-dispatch.md). Pollers only
// write the inbox; admission (#348) moves rows to admitted, denied or
// held; this stage lease-claims admitted rows and hands each to its
// consumer using the admitted payload, then marks it dispatched. Denied
// and held rows are never claimed here. Consumers:
//   - subscription poller comments (poll:github:..., poll:linear:...):
//     the thread's owner, through linearAnswers and deliverThread;
//   - activity poller items (poll:activity:...): the activity feed and
//     revert learnings;
//   - webhook rows: hook events and event triggers.

const (
	dispatchHolder = "dispatch"
	dispatchLease  = 5 * time.Minute
	dispatchBatch  = 100
	// dispatchKeyOp is the write key op that makes a comment delivery
	// happen once per delivery id, even if a lease expires mid-hand-off.
	dispatchKeyOp = "inbox.dispatch"
)

// ingestPass releases answered holds, admits every pending row, then
// dispatches every admitted row. Pollers call it after writing so their
// finds are delivered in the same pass; the admission pump runs it too.
func (c *Controller) ingestPass(ctx context.Context) {
	if err := c.releaseAnswered(ctx); err != nil && ctx.Err() == nil {
		c.log.ErrorContext(ctx, "admission release", "err", err)
	}
	// With ingest.workers external, `jobshop ingest work` admits (#443).
	for range admitBudget(c.config().Ingest.External()) {
		ok, err := c.admitNext(ctx)
		if err != nil && ctx.Err() == nil {
			c.log.ErrorContext(ctx, "admission", "err", err)
		}
		if !ok || err != nil {
			break
		}
	}
	if c.config().Ingest.ExternalDispatch() {
		return // `jobshop ingest work --dispatch` dispatches (#633)
	}
	if _, err := c.dispatchAll(ctx, dispatchHolder); err != nil && ctx.Err() == nil {
		c.log.ErrorContext(ctx, "dispatch", "err", err)
	}
}

// dispatchNext claims up to dispatchBatch admitted rows and hands them
// off. It returns how many it claimed.
func (c *Controller) dispatchNext(ctx context.Context, holder string) (int, error) {
	c.dispatchMu.Lock()
	defer c.dispatchMu.Unlock()
	var batch queue.Batch
	claimed := 0
	for range dispatchBatch {
		it, err := ingest.InboxClaim(ctx, c.store, []string{domain.InboxAdmitted}, holder, dispatchLease)
		if errors.Is(err, domain.ErrNotFound) {
			break
		}
		if err != nil {
			return claimed, err
		}
		claimed++
		batch.Add(it)
	}
	if claimed == 0 {
		return 0, nil
	}
	if err := c.enqueueHookEvents(ctx, batch.Webhooks); err != nil {
		return 0, err
	}
	c.done(ctx, holder, batch.Webhooks)
	// Webhook rows may fire event triggers (JOB-62); in the background,
	// under the tick lock.
	c.triggerEngine().Events(batch.Webhooks)
	c.dispatchActivity(ctx, holder, batch.Activity)
	c.dispatchComments(ctx, holder, batch.Comments)
	return claimed, nil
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
	if len(rows) == 0 {
		return
	}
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
func (c *Controller) dispatchActivity(ctx context.Context, holder string, rows []domain.InboxItem) {
	if len(rows) == 0 {
		return
	}
	if c.config().Activity != nil {
		c.activitySvc().Admit(ctx, queue.AdmittedActivity(rows))
	}
	c.done(ctx, holder, rows)
}

// admitBudget is how many items one pass admits in process: none when
// external workers admit.
func admitBudget(external bool) int {
	if external {
		return 0
	}
	return 1000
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

// dispatchAll runs dispatchNext as holder until nothing admitted is
// left, bounded, returning how many rows it claimed.
func (c *Controller) dispatchAll(ctx context.Context, holder string) (int, error) {
	total := 0
	for range 100 {
		n, err := c.dispatchNext(ctx, holder)
		total += n
		if n == 0 || err != nil {
			return total, err
		}
	}
	return total, nil
}
