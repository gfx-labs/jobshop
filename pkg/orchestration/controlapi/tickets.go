package controlapi

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Current resolves an omitted ticket id to the session's one in-progress
// claim. Current work is derived from claims rather than stored, so it can
// never disagree with them.
func (c Pass) Current(ctx context.Context, sc rpc.Whoami, id string) (string, error) {
	if id != "" {
		return id, nil
	}
	if sc.Admin {
		return "", fmt.Errorf("%w: ticket id is required", domain.ErrInvalid)
	}
	held, err := c.Store.List(ctx, store.Filter{Holder: sc.Session, Status: domain.StatusInProgress})
	if err != nil {
		return "", err
	}
	switch len(held) {
	case 0:
		return "", fmt.Errorf("%w: session holds no ticket; pass an id", domain.ErrInvalid)
	case 1:
		return held[0].ID, nil
	}
	return "", fmt.Errorf("%w: session holds %d tickets; pass an id", domain.ErrInvalid, len(held))
}

// CurrentTicket loads the explicit ticket or the caller's sole claim.
func (c Pass) CurrentTicket(ctx context.Context, sc rpc.Whoami, id string) (domain.Ticket, error) {
	id, err := c.Current(ctx, sc, id)
	if err != nil {
		return domain.Ticket{}, err
	}
	return c.Store.Get(ctx, id)
}

func claimOf(t domain.Ticket) store.Claim {
	return store.Claim{TicketID: t.ID, Holder: t.Holder, Fence: t.Fence, LeaseUntil: t.LeaseUntil}
}

// HeldClaim returns the claim for id. Sessions must hold it; admin acts on
// whatever claim is current.
func (c Pass) HeldClaim(ctx context.Context, sc rpc.Whoami, id string) (store.Claim, error) {
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return store.Claim{}, err
	}
	if t.Status != domain.StatusInProgress {
		return store.Claim{}, fmt.Errorf("%w: %s is %s", domain.ErrNotHolder, id, t.Status)
	}
	if !sc.Admin && t.Holder != sc.Session {
		return store.Claim{}, fmt.Errorf("%w: %s is held by %s", domain.ErrNotHolder, id, t.Holder)
	}
	return claimOf(t), nil
}

// grantedClaim is the claim on id for a session whose pool holds the
// ticket-release grant, when the ticket is held by another session of its
// project. It returns notHolder otherwise.
func (c *Service) grantedClaim(ctx context.Context, sc rpc.Whoami, id string, notHolder error) (store.Claim, error) {
	if sc.Admin || !c.hasGrant(sc, "ticket-release") {
		return store.Claim{}, notHolder
	}
	t, err := c.Store.Get(ctx, id)
	if err != nil || t.Status != domain.StatusInProgress || t.Project != sc.Project {
		return store.Claim{}, notHolder
	}
	c.Log.InfoContext(ctx, "release by grant", "ticket", id, "holder", t.Holder, "by", sc.Actor)
	return claimOf(t), nil
}

func (c *Service) create(ctx context.Context, sc rpc.Whoami, p rpc.CreateParams) (any, error) {
	proj, err := c.Project(sc, p.Project)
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
	if ticket.Kind == domain.KindTask && ticket.Pool == "" && !sc.Admin {
		ticket.Pool = sc.Pool
	}
	if ticket.Kind == domain.KindMessage {
		// A message's sender is the caller; sessions cannot speak for others.
		var f domain.MessageFields
		if len(ticket.Fields) > 0 {
			if err := json.Unmarshal(ticket.Fields, &f); err != nil {
				return nil, fmt.Errorf("%w: message fields: %w", domain.ErrInvalid, err)
			}
		}
		if !sc.Admin || f.From == "" {
			f.From = sc.Actor
		}
		if f.Interrupt {
			if err := c.CheckInterrupt(ctx, f.To); err != nil {
				return nil, err
			}
		}
		if ticket.Fields, err = json.Marshal(f); err != nil {
			return nil, err
		}
	}
	return store.Create(ctx, c.Store, sc.Actor, ticket)
}

func (c *Service) show(ctx context.Context, sc rpc.Whoami, p rpc.IDParams) (any, error) {
	t, err := c.CurrentTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	th, err := c.Store.Thread(ctx, t.ID, store.AllParts)
	if err != nil {
		return nil, err
	}
	return rpc.ShowResult{Ticket: t, Edges: th.Edges, Comments: th.Comments, History: th.History}, nil
}

// List limits session queries to the socket project.
func (c *Service) List(ctx context.Context, sc rpc.Whoami, p rpc.ListParams) (any, error) {
	if !sc.Admin {
		p.Project = sc.Project
	}
	if p.Orphaned {
		return c.Orphaned(ctx, c.Config(), p.Project, p.Limit)
	}
	f, err := p.Filter()
	if err != nil {
		return nil, err
	}
	if p.Report != "" {
		f.MetaPack, f.MetaKey, f.MetaValue = conversation.ReportPack, "state", p.Report
	}
	return c.Store.List(ctx, f)
}

func (c *Service) ready(ctx context.Context, sc rpc.Whoami, p rpc.ReadyParams) (any, error) {
	proj, err := c.Project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	return c.Store.List(ctx, store.Filter{Project: proj, Pool: p.Pool, Ready: true, Limit: p.Limit})
}

func (c *Service) checkTicketWrite(ctx context.Context, sc rpc.Whoami, holder *string, force bool, meta json.RawMessage) error {
	// An explicit empty holder on update clears the assignment and needs admin too.
	if holder != nil {
		if err := RequireAdmin(sc, "assigning"); err != nil {
			return err
		}
		if err := c.CheckAssign(ctx, *holder, force); err != nil {
			return err
		}
	}
	return rpc.CheckMetaPacks(c.Config(), meta)
}

func (c *Service) update(ctx context.Context, sc rpc.Whoami, p rpc.UpdateParams) (any, error) {
	if err := c.checkTicketWrite(ctx, sc, p.Holder, p.Force, p.Meta); err != nil {
		return nil, err
	}
	id, err := c.Current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.Admin && len(p.Fields) > 0 {
		if p.IfRevision, err = c.checkCommandSpec(ctx, id, p); err != nil {
			return nil, err
		}
	}
	return c.Store.Update(ctx, sc.Actor, id, p.Update())
}

// checkCommandSpec refuses a session's fields update that adds, replaces
// or removes a step's command definition: what a command step runs was
// accepted from a callback, and a session may edit data, not that. It
// returns the revision the update must apply to, so the check and the
// write see the same ticket.
func (c *Service) checkCommandSpec(ctx context.Context, id string, p rpc.UpdateParams) (int64, error) {
	ifRevision := p.IfRevision
	ticket, err := c.Store.Get(ctx, id)
	if err != nil || ticket.Kind != domain.KindStep {
		return ifRevision, err
	}
	changed, err := p.ChangesCommand(ticket)
	if err != nil {
		return ifRevision, err
	}
	if changed {
		return ifRevision, Forbidden("changing command definitions needs the admin socket")
	}
	if ifRevision == 0 {
		ifRevision = ticket.Revision
	}
	return ifRevision, nil
}

func (c *Service) reopen(ctx context.Context, sc rpc.Whoami, p rpc.IDParams) (any, error) {
	if err := RequireAdmin(sc, "reopen"); err != nil {
		return nil, err
	}
	return store.Reopen(ctx, c.Store, sc.Actor, p.ID)
}

// Comment redacts a comment before storing it and checking for PR links.
func (c *Service) Comment(ctx context.Context, sc rpc.Whoami, p rpc.CommentParams) (any, error) {
	id, err := c.Current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	c.RedactWrite(sc, "comment on", id, &p.Body)
	cm, err := store.AddComment(ctx, c.Store, sc.Actor, id, p.Body)
	if err != nil {
		return nil, err
	}
	if t, gerr := c.Store.Get(ctx, id); gerr == nil {
		c.NotePRRecorded(ctx, t, p.Body) // JOB-219
	}
	return cm, nil
}

func (c *Service) edgeAdd(ctx context.Context, sc rpc.Whoami, p rpc.EdgeParams) (any, error) {
	return struct{}{}, store.AddEdge(ctx, c.Store, sc.Actor, domain.Edge{From: p.From, To: p.To, Kind: p.Kind})
}

func (c *Service) edgeRemove(ctx context.Context, sc rpc.Whoami, p rpc.EdgeParams) (any, error) {
	return struct{}{}, store.RemoveEdge(ctx, c.Store, sc.Actor, domain.Edge{From: p.From, To: p.To, Kind: p.Kind})
}

func (c *Service) labelAdd(ctx context.Context, sc rpc.Whoami, p rpc.LabelParams) (any, error) {
	if err := store.AddLabel(ctx, c.Store, sc.Actor, p.ID, p.Label); err != nil {
		return nil, err
	}
	if p.Label == triggers.NeedsHumanLabel {
		c.HoldChat(ctx, p.ID)
	}
	return struct{}{}, nil
}

func (c *Service) labelRemove(ctx context.Context, sc rpc.Whoami, p rpc.LabelParams) (any, error) {
	return struct{}{}, store.RemoveLabel(ctx, c.Store, sc.Actor, p.ID, p.Label)
}
