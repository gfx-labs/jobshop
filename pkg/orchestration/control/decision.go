package control

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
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

const (
	targetLabel          = attention.TargetLabel
	grantDecisionResolve = "decision-resolve"
	grantTicketUndefer   = "ticket-undefer"
)

// Both decision grants are project-scoped and require an explicit target.
func (c *Controller) projectTicket(ctx context.Context, sc scope, id string) (domain.Ticket, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return domain.Ticket{}, err
	}
	if !sc.admin && t.Project != sc.project {
		return domain.Ticket{}, forbidden("%s is in another project", id)
	}
	return t, nil
}

func (c *Controller) decisionResolve(ctx context.Context, sc scope, p rpc.DecisionResolveParams) (any, error) {
	if err := c.requireGrant(sc, grantDecisionResolve, "decision resolve"); err != nil {
		return nil, err
	}
	t, err := c.projectTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	plan, err := attention.PlanDecision(t, p, sc.actor, github.RefNumber)
	if err != nil {
		return nil, err
	}
	switch p.Action {
	case rpc.DecisionApprove:
		err = c.approveIssue(ctx, plan.Ref, plan.IssueComment)
	case rpc.DecisionReject:
		err = c.rejectIssue(ctx, plan.Ref, plan.IssueComment)
	}
	if err != nil {
		return nil, err
	}
	if _, err := store.AddComment(ctx, c.store, sc.actor, t.ID, plan.TicketComment(c.linearIntakeState)); err != nil {
		return nil, err
	}
	// The ticket may be held (the planner parked it while holding, or a
	// session works it): close it as admin, its holder loses the claim.
	closed, err := store.Close(ctx, c.store, sc.actor, t.ID, nil, plan.Resolution)
	if err != nil {
		return nil, err
	}
	c.countClose(ctx, closed)
	var undeferred []string
	if plan.HasIssue {
		undeferred = c.undeferWaiting(ctx, t, plan, sc.actor)
	}
	c.wakeWaits()
	return rpc.DecisionResolveResult{Ticket: closed, Undeferred: undeferred}, nil
}

// undeferWaiting clears defer_until on open tickets waiting on the
// proposal: in the decision's project, with the same meta.github issue,
// or naming the issue (owner/repo#n or #n) in their title or body.
func (c *Controller) undeferWaiting(ctx context.Context, d domain.Ticket, plan attention.Decision, who string) []string {
	ts, err := c.store.List(ctx, store.Filter{Project: d.Project, Status: domain.StatusOpen, Limit: math.MaxInt32})
	if err != nil {
		c.log.WarnContext(ctx, "decision: list waiting", "ticket", d.ID, "err", err)
		return nil
	}
	now := c.now()
	var out []string
	for _, t := range ts {
		if !plan.Waiting(t, now) {
			continue
		}
		if _, err := c.clearDefer(ctx, t, who, "decision "+d.ID+" resolved"); err != nil {
			c.log.WarnContext(ctx, "decision: undefer", "ticket", t.ID, "err", err)
			continue
		}
		out = append(out, t.ID)
	}
	return out
}

// clearDefer sets defer_until to zero and notes who did it.
func (c *Controller) clearDefer(ctx context.Context, t domain.Ticket, who, why string) (domain.Ticket, error) {
	zero := time.Time{}
	u, err := c.store.Update(ctx, who, t.ID, store.Update{DeferUntil: &zero})
	if err != nil {
		return u, err
	}
	if _, err := store.AddComment(ctx, c.store, who, t.ID, "Deferral cleared: "+why); err != nil {
		c.log.WarnContext(ctx, "undefer comment", "ticket", t.ID, "err", err)
	}
	return u, nil
}

// ticketUndefer clears a ticket's deferral. Sessions need the
// ticket-undefer grant and stay in their own project (#603).
func (c *Controller) ticketUndefer(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if err := c.requireGrant(sc, grantTicketUndefer, "ticket undefer"); err != nil {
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
	return c.clearDefer(ctx, t, sc.actor, "by "+sc.actor)
}

// approveIssue adds target, removes proposed and comments. On Linear it
// also moves the open sub-issues to the intake state, since the planner
// files them in Backlog (JOB-17).
func (c *Controller) approveIssue(ctx context.Context, ref attention.Proposal, body string) error {
	if ref.Linear != "" {
		return c.approveLinear(ctx, ref.Linear, body)
	}
	base := fmt.Sprintf("/repos/%s/issues/%d", ref.Repo, ref.Issue)
	if err := c.githubWrite(ctx, ref.Repo, http.MethodPost, base+"/labels", map[string]any{"labels": []string{targetLabel}}); err != nil {
		return err
	}
	if err := c.githubWrite(ctx, ref.Repo, http.MethodDelete, base+"/labels/"+url.PathEscape(proposedLabel), nil); err != nil && !github.IsNotFound(err) {
		return err
	}
	return c.githubWrite(ctx, ref.Repo, http.MethodPost, base+"/comments", map[string]any{"body": body})
}

// rejectIssue comments and closes the issue as not planned.
func (c *Controller) rejectIssue(ctx context.Context, ref attention.Proposal, body string) error {
	if ref.Linear != "" {
		return c.rejectLinear(ctx, ref.Linear, body)
	}
	base := fmt.Sprintf("/repos/%s/issues/%d", ref.Repo, ref.Issue)
	if err := c.githubWrite(ctx, ref.Repo, http.MethodPost, base+"/comments", map[string]any{"body": body}); err != nil {
		return err
	}
	return c.githubWrite(ctx, ref.Repo, http.MethodPatch, base, map[string]any{"state": "closed", "state_reason": "not_planned"})
}

func (c *Controller) approveLinear(ctx context.Context, key, body string) error {
	cl, err := c.linearClient(key)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := cl.AddLabel(ctx, key, targetLabel); err != nil {
		return err
	}
	if err := cl.RemoveLabel(ctx, key, proposedLabel); err != nil {
		return err
	}
	lc, err := cl.GetContext(ctx, key, false)
	if err != nil {
		return err
	}
	state := c.linearIntakeState(key)
	for _, ch := range lc.Children {
		if !ch.Open() || strings.EqualFold(ch.State.Name, state) {
			continue
		}
		if _, err := cl.SetState(ctx, ch.Identifier, state); err != nil {
			return fmt.Errorf("move %s to %s: %w", ch.Identifier, state, err)
		}
	}
	return cl.AddComment(ctx, key, body)
}

func (c *Controller) rejectLinear(ctx context.Context, key, body string) error {
	cl, err := c.linearClient(key)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := cl.AddComment(ctx, key, body); err != nil {
		return err
	}
	state, err := cl.CanceledState(ctx, key)
	if err != nil {
		return err
	}
	_, err = cl.SetState(ctx, key, state)
	return err
}

func (c *Controller) linearIntakeState(key string) string {
	team, _ := linear.Team(key)
	return attention.LinearIntakeState(c.config(), team)
}

// githubWrite calls the GitHub REST API as the identity covering repo,
// else the host's gh token.
func (c *Controller) githubWrite(ctx context.Context, repo, method, path string, body any) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, err := c.githubOrHost(c.config(), "", repo).Do(ctx, github.Request{Method: method, Path: path, Body: body, Route: "/repos/{repo}"})
	return err
}
