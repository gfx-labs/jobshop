package service

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Decisions (#603, docs/notes/603-decision-resolve.md). A planner
// proposal is a ticket labeled proposed whose meta.github names the
// proposal issue. decision.resolve acts on the issue, not only on the
// ticket: approve relabels it proposed -> target, reject closes it as not
// planned, dismiss leaves it. Each closes the ticket and clears the
// deferral of tickets waiting on the proposal, so the planner resumes
// now instead of after its release --until.

// Project-scoped pool grants for acting on planner proposals and deferrals.
const (
	GrantDecisionResolve = "decision-resolve"
	GrantTicketUndefer   = "ticket-undefer"
)

// Both decision grants are project-scoped and require an explicit target.
func (c *Service) projectTicket(ctx context.Context, sc rpc.Whoami, id string) (domain.Ticket, error) {
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return domain.Ticket{}, err
	}
	if !sc.Admin && t.Project != sc.Project {
		return domain.Ticket{}, forbidden("%s is in another project", id)
	}
	return t, nil
}

// DecisionResolve applies tracker changes before closing the proposal and waking waiters.
func (c *Service) DecisionResolve(ctx context.Context, sc rpc.Whoami, p rpc.DecisionResolveParams) (any, error) {
	if err := c.RequireGrant(sc, GrantDecisionResolve, "decision resolve"); err != nil {
		return nil, err
	}
	t, err := c.projectTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	plan, err := attention.PlanDecision(t, p, sc.Actor, c.Issues.RefNumber)
	if err != nil {
		return nil, err
	}
	if key := plan.Ref.Linear; key != "" {
		switch p.Action {
		case rpc.DecisionApprove:
			err = c.Issues.ApproveLinear(ctx, key, plan.IssueComment)
		case rpc.DecisionReject:
			err = c.Issues.RejectLinear(ctx, key, plan.IssueComment)
		}
		if err != nil {
			return nil, err
		}
	}
	for _, change := range plan.GitHubChanges() {
		if err := c.Issues.GitHubWrite(ctx, plan.Ref.Repo, change); err != nil && (!change.AllowMissing || !c.Issues.IsNotFound(err)) {
			return nil, err
		}
	}
	if _, err := store.AddComment(ctx, c.Store, sc.Actor, t.ID, plan.TicketComment(c.Issues.LinearIntakeState)); err != nil {
		return nil, err
	}
	// The ticket may be held (the planner parked it while holding, or a
	// session works it): close it as admin, its holder loses the claim.
	closed, err := store.Close(ctx, c.Store, sc.Actor, t.ID, nil, plan.Resolution)
	if err != nil {
		return nil, err
	}
	c.Issues.CountClose(ctx, closed)
	var undeferred []string
	if plan.HasIssue {
		undeferred = c.undeferWaiting(ctx, t, plan, sc.Actor)
	}
	c.Issues.WakeWaits()
	return rpc.DecisionResolveResult{Ticket: closed, Undeferred: undeferred}, nil
}

// undeferWaiting clears defer_until on open tickets waiting on the
// proposal: in the decision's project, with the same meta.github issue,
// or naming the issue (owner/repo#n or #n) in their title or body.
func (c *Service) undeferWaiting(ctx context.Context, d domain.Ticket, plan attention.Decision, who string) []string {
	ts, err := c.Store.List(ctx, store.Filter{Project: d.Project, Status: domain.StatusOpen, Limit: math.MaxInt32})
	if err != nil {
		c.Log.WarnContext(ctx, "decision: list waiting", "ticket", d.ID, "err", err)
		return nil
	}
	now := c.Now()
	var out []string
	for _, t := range ts {
		if !plan.Waiting(t, now) {
			continue
		}
		if _, err := c.clearDefer(ctx, t, who, "decision "+d.ID+" resolved"); err != nil {
			c.Log.WarnContext(ctx, "decision: undefer", "ticket", t.ID, "err", err)
			continue
		}
		out = append(out, t.ID)
	}
	return out
}

// clearDefer sets defer_until to zero and notes who did it.
func (c *Service) clearDefer(ctx context.Context, t domain.Ticket, who, why string) (domain.Ticket, error) {
	zero := time.Time{}
	u, err := c.Store.Update(ctx, who, t.ID, store.Update{DeferUntil: &zero})
	if err != nil {
		return u, err
	}
	if _, err := store.AddComment(ctx, c.Store, who, t.ID, "Deferral cleared: "+why); err != nil {
		c.Log.WarnContext(ctx, "undefer comment", "ticket", t.ID, "err", err)
	}
	return u, nil
}

// TicketUndefer clears a ticket's deferral. Sessions need the
// ticket-undefer grant and stay in their own project (#603).
func (c *Service) TicketUndefer(ctx context.Context, sc rpc.Whoami, p rpc.IDParams) (any, error) {
	if err := c.RequireGrant(sc, GrantTicketUndefer, "ticket undefer"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: ticket id is required", domain.ErrInvalid)
	}
	t, err := c.projectTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if t.DeferUntil.IsZero() {
		return t, nil
	}
	return c.clearDefer(ctx, t, sc.Actor, "by "+sc.Actor)
}
