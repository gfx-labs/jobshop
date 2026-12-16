package control

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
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
		Store: c.store, Config: c.config, Root: c.root, Clock: c.clk(), Started: c.started,
		Log: c.log, Metrics: c.metrics, Queue: c.queue(),
		GitHubApp: c.githubApp, LinearClient: c.linearClientIn, AskedHuman: c.askedHuman,
		RunHooks:     c.runHooks,
		EnqueueHooks: c.enqueueHookEvents,
		Events:       func(rows []domain.InboxItem) { c.triggerEngine().Events(rows) },
		Threads:      c.threadEngine,
		DeliverThread: func(ctx context.Context, th threads.Thread, cs []threads.Comment, fs []*threads.Follower, now time.Time, window time.Duration) error {
			return c.tracker().DeliverThread(ctx, th, cs, fs, now, window)
		},
		AdmitActivity:  func(ctx context.Context, rows []rpc.ActivityItem) { c.activitySvc().Admit(ctx, rows) },
		RecordRedacted: func(actor, what, target string) { c.tracker().RecordRedacted(actor, what, target) },
	}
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
func (h queueHost) Store() store.Store               { return h.c.store }
func (h queueHost) SpoolPath() string                { return h.c.config().Ingest.SpoolPath(h.c.root) }
func (h queueHost) WakeWaits(its []domain.InboxItem) { h.c.waits.Items(its) }
func (h queueHost) Drained(its []domain.InboxItem)   { h.c.linearSvc().Delivered(its) }

func (c *Controller) ticketCreate(ctx context.Context, sc scope, p rpc.CreateParams) (any, error) {
	proj, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	ticket, err := p.NewTicket(proj)
	if err != nil {
		return nil, err
	}
	var holder *string
	if ticket.Holder != "" {
		holder = &ticket.Holder
	}
	if err := c.checkTicketWrite(ctx, sc, holder, p.Force, ticket.Meta); err != nil {
		return nil, err
	}
	// A session's follow-up task with no pool would never be claimed (#244);
	// it goes to the creator's pool, which can reroute it.
	if ticket.Kind == domain.KindTask && ticket.Pool == "" && !sc.admin {
		ticket.Pool = sc.pool
	}
	if ticket.Kind == domain.KindMessage {
		// A message's sender is the caller; sessions cannot speak for others.
		var f domain.MessageFields
		if len(ticket.Fields) > 0 {
			if err := json.Unmarshal(ticket.Fields, &f); err != nil {
				return nil, fmt.Errorf("%w: message fields: %w", domain.ErrInvalid, err)
			}
		}
		if !sc.admin || f.From == "" {
			f.From = sc.actor
		}
		if f.Interrupt {
			if err := c.checkInterrupt(ctx, f.To); err != nil {
				return nil, err
			}
		}
		if ticket.Fields, err = json.Marshal(f); err != nil {
			return nil, err
		}
	}
	return store.Create(ctx, c.store, sc.actor, ticket)
}

func (c *Controller) ticketShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	t, err := c.currentTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	th, err := c.store.Thread(ctx, t.ID, store.AllParts)
	if err != nil {
		return nil, err
	}
	return rpc.ShowResult{Ticket: t, Edges: th.Edges, Comments: th.Comments, History: th.History}, nil
}

// ticketList limits session queries to the socket project.
func (c *Controller) ticketList(ctx context.Context, sc scope, p rpc.ListParams) (any, error) {
	if !sc.admin {
		p.Project = sc.project
	}
	if p.Orphaned {
		return c.orphaned(ctx, c.config(), p.Project, p.Limit)
	}
	f, err := p.Filter()
	if err != nil {
		return nil, err
	}
	if p.Report != "" {
		f.MetaPack, f.MetaKey, f.MetaValue = conversation.ReportPack, "state", p.Report
	}
	return c.store.List(ctx, f)
}

func (c *Controller) ready(ctx context.Context, sc scope, p rpc.ReadyParams) (any, error) {
	proj, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	return c.store.List(ctx, store.Filter{Project: proj, Pool: p.Pool, Ready: true, Limit: p.Limit})
}

func (c *Controller) checkTicketWrite(ctx context.Context, sc scope, holder *string, force bool, meta json.RawMessage) error {
	// An explicit empty holder on update clears the assignment and needs admin too.
	if holder != nil {
		if err := requireAdmin(sc, "assigning"); err != nil {
			return err
		}
		if err := c.checkAssign(ctx, *holder, force); err != nil {
			return err
		}
	}
	return rpc.CheckMetaPacks(c.config(), meta)
}

func (c *Controller) ticketUpdate(ctx context.Context, sc scope, p rpc.UpdateParams) (any, error) {
	if err := c.checkTicketWrite(ctx, sc, p.Holder, p.Force, p.Meta); err != nil {
		return nil, err
	}
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.admin && len(p.Fields) > 0 {
		if p.IfRevision, err = c.checkCommandSpec(ctx, id, p); err != nil {
			return nil, err
		}
	}
	return c.store.Update(ctx, sc.actor, id, p.Update())
}

// checkCommandSpec refuses a session's fields update that adds, replaces
// or removes a step's command definition: what a command step runs was
// accepted from a callback, and a session may edit data, not that. It
// returns the revision the update must apply to, so the check and the
// write see the same ticket.
func (c *Controller) checkCommandSpec(ctx context.Context, id string, p rpc.UpdateParams) (int64, error) {
	ifRevision := p.IfRevision
	ticket, err := c.store.Get(ctx, id)
	if err != nil || ticket.Kind != domain.KindStep {
		return ifRevision, err
	}
	changed, err := p.ChangesCommand(ticket)
	if err != nil {
		return ifRevision, err
	}
	if changed {
		return ifRevision, forbidden("changing command definitions needs the admin socket")
	}
	if ifRevision == 0 {
		ifRevision = ticket.Revision
	}
	return ifRevision, nil
}

func (c *Controller) ticketReopen(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if err := requireAdmin(sc, "reopen"); err != nil {
		return nil, err
	}
	return store.Reopen(ctx, c.store, sc.actor, p.ID)
}

// comment redacts a comment before storing it and checking for PR links.
func (c *Controller) comment(ctx context.Context, sc scope, p rpc.CommentParams) (any, error) {
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	c.redactWrite(sc, "comment on", id, &p.Body)
	cm, err := store.AddComment(ctx, c.store, sc.actor, id, p.Body)
	if err != nil {
		return nil, err
	}
	if t, gerr := c.store.Get(ctx, id); gerr == nil {
		c.notePRRecorded(ctx, t, p.Body) // JOB-219
	}
	return cm, nil
}

func (c *Controller) edgeAdd(ctx context.Context, sc scope, p rpc.EdgeParams) (any, error) {
	return struct{}{}, store.AddEdge(ctx, c.store, sc.actor, domain.Edge{From: p.From, To: p.To, Kind: p.Kind})
}

func (c *Controller) edgeRemove(ctx context.Context, sc scope, p rpc.EdgeParams) (any, error) {
	return struct{}{}, store.RemoveEdge(ctx, c.store, sc.actor, domain.Edge{From: p.From, To: p.To, Kind: p.Kind})
}

func (c *Controller) labelAdd(ctx context.Context, sc scope, p rpc.LabelParams) (any, error) {
	if err := store.AddLabel(ctx, c.store, sc.actor, p.ID, p.Label); err != nil {
		return nil, err
	}
	if p.Label == triggers.NeedsHumanLabel {
		c.holdChat(ctx, p.ID)
	}
	return struct{}{}, nil
}

func (c *Controller) labelRemove(ctx context.Context, sc scope, p rpc.LabelParams) (any, error) {
	return struct{}{}, store.RemoveLabel(ctx, c.store, sc.actor, p.ID, p.Label)
}

func countedSessions(open []domain.Ticket) int { return scaleplan.Counted(open) }

func (c *Controller) assignDeferred(ctx context.Context, t domain.Ticket, session string) {
	c.sessions().AssignDeferred(ctx, t, session)
}
