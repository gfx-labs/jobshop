package ticketservice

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

// IngestPass handles the admission and dispatch stages enabled for this controller.
func (s *Service) IngestPass(ctx context.Context) {
	s.Queue.IngestPass(ctx, queue.Pass{
		Config: s.Config, ReleaseAnswered: s.ReleaseAnswered, AdmitNext: s.AdmitNext,
		Dispatch: func(ctx context.Context) (int, error) { return s.DispatchAll(ctx, dispatchHolder) },
	})
}

// DispatchAll leases admitted rows under holder and delivers them in batches.
func (s *Service) DispatchAll(ctx context.Context, holder string) (int, error) {
	return s.Queue.DispatchAll(ctx, holder, queue.Dispatch{
		Claim: func(ctx context.Context, holder string) (domain.InboxItem, error) {
			return ingest.InboxClaim(ctx, s.Store, []string{domain.InboxAdmitted}, holder, dispatchLease)
		},
		EnqueueHooks: s.EnqueueHooks,
		Done:         s.done,
		Events:       s.Events,
		Activity:     s.dispatchActivity,
		Comments:     s.dispatchComments,
	})
}

// done marks rows dispatched. A lost lease is logged: the row is then
// claimed again, and the consumers are idempotent.
func (s *Service) done(ctx context.Context, holder string, rows []domain.InboxItem) {
	for _, it := range rows {
		if _, err := ingest.InboxSetState(ctx, s.Store, it.ID, holder, store.InboxUpdate{State: domain.InboxDispatched}); err != nil {
			s.Log.WarnContext(ctx, "dispatch: mark dispatched", "delivery", it.DeliveryID, "err", err)
		}
	}
}

// dispatchComments delivers admitted poller comments, grouped by thread
// so a thread's news arrives as one message, as the poller used to send.
func (s *Service) dispatchComments(ctx context.Context, holder string, rows []domain.InboxItem) {
	cfg := s.Config()
	if cfg.Subscriptions == nil {
		s.done(ctx, holder, rows)
		return
	}
	now := s.Clock.Now()
	window := config.Duration(cfg.Subscriptions.ResumeWindow, threads.DefaultResume)
	engine := s.Threads()
	_, byThread, _, err := engine.Followers(ctx, window, now)
	if err != nil {
		s.Log.WarnContext(ctx, "dispatch: followers", "err", err)
		return // leases expire; retried
	}
	groups, skip := queue.GroupComments(rows, byThread, engine.Ignored, func(key, delivery string) (bool, error) {
		wk, err := writekey.Claim(ctx, s.Store, key, dispatchKeyOp, holder)
		if err != nil {
			s.Log.WarnContext(ctx, "dispatch: write key", "delivery", delivery, "err", err)
			return false, err
		}
		return wk.Done, nil
	})
	s.done(ctx, holder, skip)
	for _, g := range groups {
		k := g.ThreadKey
		if err := s.DeliverThread(ctx, g.Thread, g.Comments, byThread[k], now, window); err != nil {
			s.Log.WarnContext(ctx, "subscriptions: deliver", "thread", k, "err", err)
			continue // leases expire; retried
		}
		for _, key := range g.Keys {
			if _, err := writekey.Finish(ctx, s.Store, key, "delivered"); err != nil {
				s.Log.WarnContext(ctx, "dispatch: finish write key", "key", key, "err", err)
			}
		}
		s.done(ctx, holder, g.Rows)
	}
}

// dispatchActivity adds admitted activity items to the feed and checks
// merges for reverts.
func (s *Service) dispatchActivity(ctx context.Context, rows []domain.InboxItem) {
	if s.Config().Activity != nil {
		s.AdmitActivity(ctx, queue.AdmittedActivity(rows))
	}
}

// IngestDispatch dispatches admitted rows for `jobshop ingest work
// --dispatch` (#633). The rows are claimed under the worker's own holder,
// so its leases fence it against the controller and other workers like
// any dispatcher; the dispatch/<row id> write key keeps a row whose lease
// expired mid-hand-off from being delivered twice.
func (s *Service) IngestDispatch(ctx context.Context, p rpc.IngestClaimParams) (rpc.IngestDispatchResult, error) {
	if err := rpc.ValidWorker(p.Worker); err != nil {
		return rpc.IngestDispatchResult{}, err
	}
	s.Queue.Beat(p, false, false)
	n, err := s.DispatchAll(ctx, queue.WorkerPrefix+p.Worker)
	if err != nil {
		return rpc.IngestDispatchResult{}, err
	}
	return rpc.IngestDispatchResult{Dispatched: n}, nil
}
