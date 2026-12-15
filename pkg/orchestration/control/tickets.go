package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/artifacts"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) tickets() *ticketservice.Service {
	return c.services.tickets.get(func() *ticketservice.Service { return newTicketService(c) })
}

func newTicketService(c *Controller) *ticketservice.Service {
	return &ticketservice.Service{
		Store: ticketStore{c}, Config: c.config, Root: c.root, Clock: c.clk(), Started: c.started,
		Log: c.log, Metrics: c.metrics, Queue: c.queue(),
		GitHubApp: c.githubApp, LinearClient: c.linearClientIn, AskedHuman: c.askedHuman,
		// Hooks and the tracker both depend on this service during construction.
		RunHooks: func(ctx context.Context, cfg *config.Config, ev hooks.GuardEvent) hooks.Answer {
			return c.hooks().Run(ctx, cfg, ev)
		},
		EnqueueHooks: func(ctx context.Context, rows []domain.InboxItem) error { return c.hooks().EnqueueEvents(ctx, rows) },
		Events:       func(rows []domain.InboxItem) { c.triggerEngine().Events(rows) },
		Threads:      c.threadEngine,
		DeliverThread: func(ctx context.Context, th threads.Thread, cs []threads.Comment, fs []*threads.Follower, now time.Time, window time.Duration) error {
			return c.tracker().DeliverThread(ctx, th, cs, fs, now, window)
		},
		AdmitActivity:  func(ctx context.Context, rows []rpc.ActivityItem) { c.activitySvc().Admit(ctx, rows) },
		RecordRedacted: func(actor, what, target string) { c.tracker().RecordRedacted(actor, what, target) },
	}
}

type ticketStore struct{ c *Controller }

func (h ticketStore) Get(ctx context.Context, id string) (domain.Ticket, error) {
	return h.c.store.Get(ctx, id)
}

func (h ticketStore) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	return h.c.store.List(ctx, f)
}

func (h ticketStore) Update(ctx context.Context, actor, id string, u store.Update) (domain.Ticket, error) {
	return h.c.store.Update(ctx, actor, id, u)
}

func (h ticketStore) Create(ctx context.Context, actor string, nt store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, h.c.store, actor, nt)
}

func (h ticketStore) AddComment(ctx context.Context, actor, id, body string) (domain.Comment, error) {
	return store.AddComment(ctx, h.c.store, actor, id, body)
}

func (h ticketStore) Collection(ctx context.Context, spec store.CollectionSpec) (store.Collection, error) {
	return h.c.store.Collection(ctx, spec)
}

func (c *Controller) signalIngest(ctx context.Context, cfg *config.Config, signal string) ([]triggers.Finding, error) {
	return c.tickets().SignalIngest(ctx, cfg, signal)
}

// Ingest drain RPCs (#335, #679, docs/notes/679-ingest-queue.md). The
// spool, the drain loop and the notifier are pkg/orchestration/ingest/queue;
// these handlers check the caller and call it.

// pumpDrain drains on a timer and on wakeups until the controller stops.
// stop closes the spool once every writer is done.
func (c *Controller) pumpDrain() { c.queue().RunDrain(c.ctx) }

func (c *Controller) ingestClaim(ctx context.Context, sc scope, p rpc.IngestClaimParams) (any, error) {
	if err := requireAdmin(sc, "ingest claim"); err != nil {
		return nil, err
	}
	return c.tickets().IngestClaim(ctx, p)
}

func (c *Controller) ingestAdmit(ctx context.Context, sc scope, p rpc.IngestAdmitParams) (any, error) {
	if err := requireAdmin(sc, "ingest admit"); err != nil {
		return nil, err
	}
	return c.tickets().IngestAdmit(ctx, p)
}

func (c *Controller) ingestDispatchMethod(ctx context.Context, sc scope, p rpc.IngestClaimParams) (any, error) {
	if err := requireAdmin(sc, "ingest dispatch"); err != nil {
		return nil, err
	}
	return c.tickets().IngestDispatch(ctx, p)
}

func (c *Controller) ingestWorkersMethod(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, "attention", "ingest workers"); err != nil {
		return nil, err
	}
	return c.tickets().IngestWorkers(ctx)
}

// ingestDrainMethod is `jobshop ingest drain`: one drain pass through the
// admin socket, for running it on demand or from outside the controller.
func (c *Controller) ingestDrainMethod(ctx context.Context, sc scope, p rpc.IngestDrainParams) (any, error) {
	if err := requireAdmin(sc, "ingest drain"); err != nil {
		return nil, err
	}
	return c.tickets().IngestDrain(ctx, p)
}

// ingestNotify is a receiver's append signal (#679): `ingest serve`
// calls it after each new spool row, so the drain runs now.
func (c *Controller) ingestNotify(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "ingest notify"); err != nil {
		return nil, err
	}
	c.queue().WakeDrain()
	return nil, nil
}

// ingestNext is the inbox long poll (#679): it blocks until the inbox
// changed since p.After (an append or an admission), the timeout, or
// controller stop. External workers run a pass after each return.
func (c *Controller) ingestNext(ctx context.Context, sc scope, p rpc.IngestNextParams) (any, error) {
	if err := requireAdmin(sc, "ingest next"); err != nil {
		return nil, err
	}
	return c.queue().Next(ctx, p.After, time.Duration(p.TimeoutMS)*time.Millisecond), nil
}

// queueHost is the controller as queue.Host.
type queueHost struct{ c *Controller }

func (h queueHost) Clock() clock.Clock               { return h.c.clk() }
func (h queueHost) Store() ingest.InboxStore         { return h.c.store }
func (h queueHost) SpoolPath() string                { return h.c.config().Ingest.SpoolPath(h.c.root) }
func (h queueHost) WakeWaits(its []domain.InboxItem) { h.c.waits.Items(its) }
func (h queueHost) Drained(its []domain.InboxItem)   { h.c.linearSvc().Delivered(its) }

func (c *Controller) artifacts(sc scope) artifacts.Service {
	return artifacts.Service{
		Root: c.root, Store: c.store, Config: c.config, Actor: sc.actor, Project: sc.project, Pool: sc.pool, Session: sc.session, Admin: sc.admin,
		CurrentTicket:  func(ctx context.Context, id string) (domain.Ticket, error) { return c.currentTicket(ctx, sc, id) },
		RedactFile:     func(path string) (bool, error) { return ticketservice.RedactFile(c.redactor(nil), path) },
		RecordRedacted: func(id string) { c.tickets().RecordRedacted(sc.actor, "artifact", id) },
		RedactWrite:    func(id string, texts ...*string) { c.redactWrite(sc, "artifact", id, texts...) }, SetPackMeta: c.tickets().SetPackMeta,
	}
}

func (c *Controller) artifactDeliver(ctx context.Context, sc scope, p rpc.ArtifactDeliverParams) (any, error) {
	return c.artifacts(sc).Deliver(ctx, p)
}

func (c *Controller) artifactList(ctx context.Context, sc scope, p rpc.ArtifactListParams) (any, error) {
	return c.artifacts(sc).List(ctx, p)
}

func (c *Controller) artifactShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	return c.artifacts(sc).Show(ctx, p)
}

func (c *Controller) artifactAck(ctx context.Context, sc scope, p rpc.ArtifactAckParams) (any, error) {
	return c.artifacts(sc).Ack(ctx, p)
}

// pruneArtifacts deletes attachments of artifacts acked longer than
// artifacts.retention ago and marks their files pruned. The ticket stays.
func (c *Controller) pruneArtifacts(ctx context.Context, cfg *config.Config) {
	now := c.now()
	if !c.cleanup.ArtifactsDue(now) {
		return
	}
	n, err := c.artifacts(scope{}).PruneBefore(ctx, now.Add(-cfg.Artifacts.RetentionDuration()))
	c.logPrune(ctx, "artifact prune", "artifacts pruned", "artifacts", int64(n), err)
}

func countedSessions(open []domain.Ticket) int { return scaleplan.Counted(open) }

func (c *Controller) assignDeferred(ctx context.Context, t domain.Ticket, session string) {
	c.sessions().AssignDeferred(ctx, t, session)
}
