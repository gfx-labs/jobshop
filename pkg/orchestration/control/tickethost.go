package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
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
