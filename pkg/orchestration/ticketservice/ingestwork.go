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
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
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
		items = append(items, rpc.AttentionItem{Kind: rpc.AttentionIngest, ID: "ingest-backlog", Title: f.Detail, Since: s.Clock.Now().Add(-cfg.Ingest.BacklogAge())})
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
	if s.Clock.Now().Sub(last) < in.WorkerMissingAfter() {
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
	n, err := ingest.InboxCountOlder(ctx, s.Store, domain.InboxPending, s.Clock.Now().Add(-in.BacklogAge()))
	if err != nil || n <= int64(in.BacklogMax) {
		return triggers.Finding{}, false, err
	}
	return triggers.Finding{
		Signal: config.SignalIngestBacklog, Subject: "ingest-backlog",
		Detail: fmt.Sprintf("%d pending inbox items older than %s (ingest.backlog_max %d)", n, in.BacklogAge(), in.BacklogMax),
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
	s.Metrics.IngestWorkers.Record(ctx, s.Queue.Live(s.Clock.Now().Add(-cfg.Ingest.WorkerMissingAfter())))
}
