package ticketservice

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Ingest split mode (#443, docs/notes/443-ingest-workers.md). With
// ingest.workers external the controller does not admit; `jobshop ingest
// work` processes claim pending items over the admin socket, run the
// hooks themselves and report the run. The controller keeps every store
// write: the claim, the needs-human ticket for a hold and the state. The
// worker loop, heartbeats and hook runner are pkg/orchestration/ingest/queue;
// the heartbeats are in memory, so after a controller restart the missing
// worker clock starts at the restart.

// IngestClaim leases one pending item to an external worker.
func (s *Service) IngestClaim(ctx context.Context, p rpc.IngestClaimParams) (rpc.IngestClaimResult, error) {
	if err := rpc.ValidWorker(p.Worker); err != nil {
		return rpc.IngestClaimResult{}, err
	}
	cfg := s.Config()
	if !cfg.Ingest.External() {
		s.Queue.Beat(p, false, false)
		return rpc.IngestClaimResult{}, fmt.Errorf("%w: ingest.workers is not external; the controller admits", domain.ErrConflict)
	}
	hooks := queue.Hooks(cfg)
	lease := queue.Lease(hooks)
	it, err := ingest.InboxClaim(ctx, s.Store, []string{domain.InboxPending}, queue.WorkerPrefix+p.Worker, lease)
	if errors.Is(err, domain.ErrNotFound) {
		s.Queue.Beat(p, false, false)
		return rpc.IngestClaimResult{}, nil
	}
	if err != nil {
		return rpc.IngestClaimResult{}, err
	}
	s.Queue.Beat(p, true, false)
	_, answered := s.humanAnswer(ctx, it.DeliveryID)
	return rpc.IngestClaimResult{Item: &it, Hooks: hooks, Project: cfg.DefaultProject, Answered: answered, LeaseMS: lease.Milliseconds()}, nil
}

// IngestAdmit stores a worker's run for an item it still leases.
func (s *Service) IngestAdmit(ctx context.Context, p rpc.IngestAdmitParams) (domain.InboxItem, error) {
	if err := rpc.ValidWorker(p.Worker); err != nil {
		return domain.InboxItem{}, err
	}
	var run queue.Run
	if err := json.Unmarshal(p.Run, &run); err != nil {
		return domain.InboxItem{}, fmt.Errorf("%w: run: %w", domain.ErrInvalid, err)
	}
	it, err := ingest.InboxGet(ctx, s.Store, p.ID)
	if err != nil {
		return domain.InboxItem{}, err
	}
	// The worker may not move the item to another delivery.
	run.Event.On, run.Event.DeliveryID, run.Event.Source = queue.On, it.DeliveryID, it.Source
	if run.Results == nil {
		run.Results = []queue.Result{}
	}
	if err := s.finishAdmission(ctx, it, queue.WorkerPrefix+p.Worker, run); err != nil {
		return domain.InboxItem{}, err
	}
	s.Queue.Beat(rpc.IngestClaimParams{Worker: p.Worker}, false, true)
	got, err := ingest.InboxGet(ctx, s.Store, p.ID)
	if err != nil {
		return domain.InboxItem{}, err
	}
	return got, nil
}

// IngestWorkers lists the external workers' heartbeats.
func (s *Service) IngestWorkers(ctx context.Context) (rpc.IngestWorkersResult, error) {
	counts, err := ingest.InboxCounts(ctx, s.Store)
	if err != nil {
		return rpc.IngestWorkersResult{}, err
	}
	mode := cmp.Or(s.Config().Ingest.Workers, config.IngestWorkersInternal)
	return rpc.IngestWorkersResult{Mode: mode, Workers: s.Queue.Workers(), Counts: counts}, nil
}

// lastWorkerBeat is the newest heartbeat, or the controller's start when
// no worker has called since.
func (s *Service) lastWorkerBeat() time.Time { return s.Queue.LastBeat(s.Started) }

// IngestAttention lists a missing external worker and an admission
// backlog. The same conditions are the ingest_worker and
// ingest_backlog scan signals.
func (s *Service) IngestAttention(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	var items []rpc.AttentionItem
	if f, ok := s.missingWorker(cfg); ok {
		items = append(items, rpc.AttentionItem{Kind: rpc.AttentionIngest, ID: "ingest-worker", Title: f.Detail, Since: s.lastWorkerBeat()})
	}
	f, ok, err := s.ingestBacklog(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if ok {
		items = append(items, rpc.AttentionItem{Kind: rpc.AttentionIngest, ID: "ingest-backlog", Title: f.Detail, Since: s.Clock.Now().Add(-cfg.Ingest.BacklogAfter.Or(config.DefaultBacklogAfter))})
	}
	return items, nil
}

// missingWorker: external mode and no worker heartbeat for
// ingest.worker_missing.
func (s *Service) missingWorker(cfg *config.Config) (triggers.Finding, bool) {
	in := cfg.Ingest
	if !in.External() && !in.ExternalDispatch() {
		return triggers.Finding{}, false
	}
	last := s.lastWorkerBeat()
	if s.Clock.Now().Sub(last) < in.WorkerMissing.Or(config.DefaultWorkerMissing) {
		return triggers.Finding{}, false
	}
	return triggers.Finding{
		Signal: config.SignalIngestWorker, Subject: "ingest-worker@" + last.UTC().Format("20060102T150405Z"),
		Detail: fmt.Sprintf("ingest.workers or ingest.dispatch is external and no `jobshop ingest work` has called for %s; pending items are not admitted or admitted ones not dispatched", triggers.Ago(s.Clock.Now(), last)),
	}, true
}

// ingestBacklog: more than ingest.backlog_max pending items older than
// ingest.backlog_after.
func (s *Service) ingestBacklog(ctx context.Context, cfg *config.Config) (triggers.Finding, bool, error) {
	in := cfg.Ingest
	age := in.BacklogAfter.Or(config.DefaultBacklogAfter)
	n, err := ingest.InboxCountOlder(ctx, s.Store, domain.InboxPending, s.Clock.Now().Add(-age))
	if err != nil || n <= int64(in.BacklogMax) {
		return triggers.Finding{}, false, err
	}
	return triggers.Finding{
		Signal: config.SignalIngestBacklog, Subject: "ingest-backlog",
		Detail: fmt.Sprintf("%d pending inbox items older than %s (ingest.backlog_max %d)", n, age, in.BacklogMax),
	}, true, nil
}

// SignalIngest checks worker availability or backlog age for a trigger scan.
func (s *Service) SignalIngest(ctx context.Context, cfg *config.Config, signal string) ([]triggers.Finding, error) {
	if signal == config.SignalIngestWorker {
		if f, ok := s.missingWorker(cfg); ok {
			return []triggers.Finding{f}, nil
		}
		return nil, nil
	}
	f, ok, err := s.ingestBacklog(ctx, cfg)
	if !ok {
		return nil, err
	}
	return []triggers.Finding{f}, nil
}

// RecordInboxGauges records inbox counts by state and live workers.
func (s *Service) RecordInboxGauges(ctx context.Context, cfg *config.Config) {
	counts, err := ingest.InboxCounts(ctx, s.Store)
	if err != nil {
		return
	}
	for st, n := range counts {
		s.Metrics.Inbox.Record(ctx, n, metric.WithAttributes(telemetry.AttrState.String(st)))
	}
	s.Metrics.IngestWorkers.Record(ctx, s.Queue.Live(s.Clock.Now().Add(-cfg.Ingest.WorkerMissing.Or(config.DefaultWorkerMissing))))
}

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

// IngestDrain runs a single drain pass, optionally from a caller-selected spool.
func (s *Service) IngestDrain(ctx context.Context, p rpc.IngestDrainParams) (rpc.IngestDrainResult, error) {
	var res ingest.DrainResult
	var err error
	if p.Spool != "" {
		res, err = s.Queue.DrainFile(ctx, s.Root.Path(p.Spool))
	} else {
		res, err = s.Queue.DrainOnce(ctx)
	}
	if err != nil {
		return rpc.IngestDrainResult{}, err
	}
	return rpc.IngestDrainResult{Moved: res.Moved, Fresh: res.Fresh, Bad: res.Bad}, nil
}
