package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Waits (#381). A task or step with fields.wait is out of the ready
// frontier. The controller evaluates its conditions on the subscription
// poll interval and when the ingest drain moves a webhook delivery, then
// clears the wait: the ticket becomes ready, pre-assigned to the session
// that parked it when resume is set. A PR that merges, closes or moves
// its head invalidates review and checks conditions bound to the old
// head; that also clears the wait, with the reason, so the agent decides
// again. Past its timeout a wait is labeled needs-human once.

// linearWaitSource reads a Linear issue for linear.state and
// linear.label. Tests replace it.
type linearWaitSource interface {
	IssueContext(ctx context.Context, key string) (linear.Context, error)
}

// liveLinearWait reads through the identity covering the issue's team.
type liveLinearWait struct{ c *Controller }

func (l liveLinearWait) IssueContext(ctx context.Context, key string) (linear.Context, error) {
	var is linear.Context
	err := l.c.linearSvc().DoKey(ctx, key, func(ctx context.Context, cl *linear.Client) error {
		var err error
		is, err = cl.GetContext(ctx, key, false)
		return err
	})
	return is, err
}

// waitEvery is the poll interval: the subscriptions interval when set.
func (c *Controller) waitEvery() time.Duration {
	if s := c.config().Subscriptions; s != nil {
		return config.Duration(s.Interval, threads.DefaultInterval)
	}
	return threads.DefaultInterval
}

func (c *Controller) waitSrc() workflow.Source {
	if c.waitSource != nil {
		return c.waitSource
	}
	return github.CLI{}
}

func (c *Controller) linearWaitSrc() linearWaitSource {
	if c.linearWait != nil {
		return c.linearWait
	}
	return liveLinearWait{c: c}
}

// waitOf returns fields.wait of a task or step, nil for none.
func waitOf(t domain.Ticket) *domain.Wait { return domain.WaitOf(t) }

func withWait(t domain.Ticket, w *domain.Wait) (json.RawMessage, error) {
	return workflow.WithWait(t, w)
}

// Wait decisions only apply to the snapshot that was evaluated.
func (c *Controller) writeWait(ctx context.Context, actor string, t domain.Ticket, w *domain.Wait, u store.Update) (domain.Ticket, error) {
	fields, err := withWait(t, w)
	if err != nil {
		return t, err
	}
	u.Fields, u.IfRevision = fields, t.Revision
	return c.store.Update(ctx, actor, t.ID, u)
}

// waitAdd parks a ticket. A held ticket is released as a deferral, not a
// failed attempt; with resume the wait remembers the session.
func (c *Controller) waitAdd(ctx context.Context, sc scope, p rpc.WaitAddParams) (any, error) {
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindTask && t.Kind != domain.KindStep {
		return nil, fmt.Errorf("%w: only tasks and steps wait (%s is a %s)", domain.ErrInvalid, id, t.Kind)
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: %s", domain.ErrClosed, id)
	}
	if !sc.admin && t.Project != sc.project {
		return nil, forbidden("%s is in another project", id)
	}
	var held *store.Claim
	if t.Status == domain.StatusInProgress {
		cl, err := c.heldClaim(ctx, sc, id)
		if err != nil {
			return nil, err
		}
		held = &cl
	}
	now := c.now().UTC()
	w := &domain.Wait{Conds: p.Conds, Reason: strings.TrimSpace(p.Reason), Owner: p.Owner, Resume: p.Resume, Since: now, By: sc.actor}
	if p.Any {
		w.Mode = domain.WaitAny
	}
	if p.Timeout != nil {
		if !p.Timeout.After(now) {
			return nil, fmt.Errorf("%w: timeout must be in the future", domain.ErrInvalid)
		}
		w.Timeout = p.Timeout.UTC()
	}
	if p.Resume {
		w.Session = cmp.Or(t.Holder, sc.session)
	}
	if err := workflow.TicketSource(c.store.Get).ValidateWait(ctx, w, c.opt.Commit, func(q domain.Ticket) error {
		if q.Project != t.Project {
			return forbidden("question %s is in another project", q.ID)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if t, err = c.writeWait(ctx, sc.actor, t, w, store.Update{}); err != nil {
		return nil, err
	}
	if held != nil {
		held.Fence = t.Fence
		// A release with until is a deferral: not a failed attempt.
		if t, err = c.store.Release(ctx, "", held.TicketID, held, store.Outcome{Reason: "waiting: " + w.Reason, Until: now}); err != nil {
			return nil, err
		}
	}
	c.wakeWaits()
	return t, nil
}

// waitList lists waiting tickets.
func (c *Controller) waitList(ctx context.Context, sc scope, p rpc.WaitListParams) (any, error) {
	proj := p.Project
	if !sc.admin {
		proj = sc.project
	}
	ts, err := c.waiting(ctx, proj)
	if err != nil {
		return nil, err
	}
	out := []rpc.WaitItem{}
	for _, t := range ts {
		out = append(out, rpc.WaitItem{ID: t.ID, Project: t.Project, Title: t.Title, Wait: *waitOf(t)})
	}
	return out, nil
}

// waitClear removes a wait by hand.
func (c *Controller) waitClear(ctx context.Context, sc scope, p rpc.WaitClearParams) (any, error) {
	if p.ID == "" {
		return nil, fmt.Errorf("%w: ticket id is required", domain.ErrInvalid)
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.admin && t.Project != sc.project {
		return nil, forbidden("%s is in another project", p.ID)
	}
	w := waitOf(t)
	if w == nil {
		return t, nil
	}
	why := "cleared by " + sc.actor
	if p.Reason != "" {
		why += ": " + p.Reason
	}
	return c.clearWait(ctx, t, w, why)
}

// waiting is every open task or step with a wait, in project (empty: all).
func (c *Controller) waiting(ctx context.Context, project string) ([]domain.Ticket, error) {
	return workflow.Waiting(func(k domain.Kind) ([]domain.Ticket, error) {
		return c.store.List(ctx, store.Filter{Project: project, Kind: k, Status: domain.StatusOpen, Limit: math.MaxInt32})
	})
}

// clearWait removes the wait, notes why on the ticket and, with resume,
// pre-assigns it to the session that parked it while that is open and
// idle. A busy one leaves the ticket in its pool (JOB-120).
func (c *Controller) clearWait(ctx context.Context, t domain.Ticket, w *domain.Wait, why string) (domain.Ticket, error) {
	// The cleared wait and its comment must be visible together (JOB-39).
	u := store.Update{Comment: fmt.Sprintf("Wait (%s) ended: %s", w.Reason, why)}
	if w.TimedOut && slices.Contains(t.Labels, needsHumanLabel) {
		u.RemoveLabels = []string{needsHumanLabel}
	}
	if w.Resume && w.Session != "" && t.Holder == "" {
		holder, busy := workflow.TicketSource(c.store.Get).ResumeHolder(ctx, w.Session, func() ([]domain.Ticket, error) {
			return c.store.List(ctx, store.Filter{Holder: w.Session, Status: domain.StatusInProgress, Limit: 1})
		})
		switch {
		case holder != "":
			u.Holder = &holder
		case busy != "":
			u.Comment += fmt.Sprintf("\n\nSession %s is busy on %s, so this goes back to pool %s for any idle session.", w.Session, busy, t.Pool)
		}
	}
	t, err := c.writeWait(ctx, "controller", t, nil, u)
	if err != nil {
		return t, err
	}
	c.log.InfoContext(ctx, "wait cleared", "ticket", t.ID, "why", why)
	return t, nil
}

// pollWaits runs one pass over every waiting ticket.
func (c *Controller) pollWaits(ctx context.Context, src workflow.Source, ths threads.Source) {
	c.reconcileWaits(ctx, src, ths, nil)
}

// A nil filter is the periodic full pass. Targeted wakes use the same snapshots.
func (c *Controller) reconcileWaits(ctx context.Context, src workflow.Source, ths threads.Source, subjects map[string]bool) {
	c.waitMu.Lock()
	defer c.waitMu.Unlock()
	ts, err := c.waiting(ctx, "")
	if err != nil {
		if ctx.Err() == nil {
			c.log.WarnContext(ctx, "waits: list", "err", err)
		}
		return
	}
	// The pass starts after the list: every observation it caches is newer
	// than the snapshots it is applied to (JOB-144).
	pass := c.newWaitPass(src, ths)
	for _, t := range ts {
		if subjects != nil && !workflow.Names(waitOf(t), subjects) {
			continue
		}
		if err := c.evalWait(ctx, pass, t); err != nil && ctx.Err() == nil {
			c.log.WarnContext(ctx, "waits: evaluate", "ticket", t.ID, "err", err)
		}
	}
}

// evalWait evaluates one ticket's wait with the engine and applies the
// decision. t is the snapshot the decision was made from: every write
// below is at t's revision, so a wait that was cleared, replaced or
// re-parked since the snapshot (by a person, a release, an agent) makes
// the write fail with store.ErrConflict instead of acting on a stale
// observation. The next pass or wake evaluates the current wait.
func (c *Controller) evalWait(ctx context.Context, pass *workflow.Pass, t domain.Ticket) error {
	w := waitOf(t)
	if w == nil {
		return nil
	}
	d := workflow.Evaluate(ctx, pass, *w, c.now().UTC())
	if d.Clear {
		_, err := c.clearWait(ctx, t, w, d.Why)
		return err
	}
	var errs []error
	for _, err := range d.Errs {
		// A Linear outage is logged once by linearCall, not per wait.
		if !linearsvc.Down(err) {
			errs = append(errs, err)
		}
	}
	if d.Save {
		var err error
		if t, err = c.writeWait(ctx, "controller", t, &d.Wait, store.Update{}); err != nil {
			return err
		}
	}
	if d.TimedOut {
		w = &d.Wait
		if err := store.AddLabel(ctx, c.store, "controller", t.ID, needsHumanLabel); err != nil {
			return err
		}
		owner := cmp.Or(w.Owner, "unset")
		_, _ = store.AddComment(ctx, c.store, "controller", t.ID, fmt.Sprintf("Wait (%s) passed its timeout %s; owner %s. Clear it with `jobshop wait clear %s`.", w.Reason, w.Timeout.Format(time.RFC3339), owner, t.ID))
		c.log.WarnContext(ctx, "wait timed out", "ticket", t.ID, "reason", w.Reason, "owner", w.Owner)
		c.holdChat(ctx, t.ID)
	}
	return errors.Join(errs...)
}

// waitSources is what a pass observes through: the gh and Linear
// adapters, this controller's runs and subscription filters, and its
// build commit.
func (c *Controller) waitSources(src workflow.Source, ths threads.Source) workflow.Sources {
	tickets := workflow.TicketSource(c.store.Get)
	return workflow.Sources{
		GitHub:    src,
		Linear:    c.linearWaitSrc(),
		Runs:      tickets,
		Questions: tickets,
		Replies:   threads.Replies{E: c.threadEngine(), Src: ths},
		Commit:    c.opt.Commit,
	}
}

func (c *Controller) newWaitPass(src workflow.Source, ths threads.Source) *workflow.Pass {
	return workflow.NewPass(c.waitSources(src, ths))
}
