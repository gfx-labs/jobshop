package runservice

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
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

// waitEvery is the poll interval: the subscriptions interval when set.
func (c *Live) waitEvery() time.Duration {
	if s := c.Config().Subscriptions; s != nil {
		return config.Duration(s.Interval, threads.DefaultInterval)
	}
	return threads.DefaultInterval
}

// WriteWait applies a wait decision only to the snapshot that was evaluated.
func (c *Service) WriteWait(ctx context.Context, actor string, t domain.Ticket, w *domain.Wait, u store.Update) (domain.Ticket, error) {
	fields, err := workflow.WithWait(t, w)
	if err != nil {
		return t, err
	}
	u.Fields, u.IfRevision = fields, t.Revision
	return c.Store.Update(ctx, actor, t.ID, u)
}

// WaitAdd parks a ticket. A held ticket is released as a deferral, not a
// failed attempt; with resume the wait remembers the session.
func (c *Service) WaitAdd(ctx context.Context, sc Caller, p rpc.WaitAddParams) (any, error) {
	id, err := sc.Current(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindTask && t.Kind != domain.KindStep {
		return nil, fmt.Errorf("%w: only tasks and steps wait (%s is a %s)", domain.ErrInvalid, id, t.Kind)
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: %s", domain.ErrClosed, id)
	}
	if !sc.Admin && t.Project != sc.Project {
		return nil, forbidden("%s is in another project", id)
	}
	var held *store.Claim
	if t.Status == domain.StatusInProgress {
		cl, err := sc.HeldClaim(ctx, id)
		if err != nil {
			return nil, err
		}
		held = &cl
	}
	now := c.Clock.Now().UTC()
	w := &domain.Wait{Conds: p.Conds, Reason: strings.TrimSpace(p.Reason), Owner: p.Owner, Resume: p.Resume, Since: now, By: sc.Actor}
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
		w.Session = cmp.Or(t.Holder, sc.Session)
	}
	if err := workflow.TicketSource(c.Store.Get).ValidateWait(ctx, w, c.Commit, func(q domain.Ticket) error {
		if q.Project != t.Project {
			return forbidden("question %s is in another project", q.ID)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if t, err = c.WriteWait(ctx, sc.Actor, t, w, store.Update{}); err != nil {
		return nil, err
	}
	if held != nil {
		held.Fence = t.Fence
		// A release with until is a deferral: not a failed attempt.
		if t, err = c.Store.Release(ctx, "", held.TicketID, held, store.Outcome{Reason: "waiting: " + w.Reason, Until: now}); err != nil {
			return nil, err
		}
	}
	c.Wakes.All()
	return t, nil
}

// WaitList lists waiting tickets.
func (c *Service) WaitList(ctx context.Context, sc rpc.Whoami, p rpc.WaitListParams) (any, error) {
	proj := p.Project
	if !sc.Admin {
		proj = sc.Project
	}
	ts, err := c.Waiting(ctx, proj)
	if err != nil {
		return nil, err
	}
	out := []rpc.WaitItem{}
	for _, t := range ts {
		out = append(out, rpc.WaitItem{ID: t.ID, Project: t.Project, Title: t.Title, Wait: *domain.WaitOf(t)})
	}
	return out, nil
}

// WaitClear removes a wait by hand.
func (c *Service) WaitClear(ctx context.Context, sc rpc.Whoami, p rpc.WaitClearParams) (any, error) {
	if p.ID == "" {
		return nil, fmt.Errorf("%w: ticket id is required", domain.ErrInvalid)
	}
	t, err := c.Store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.Admin && t.Project != sc.Project {
		return nil, forbidden("%s is in another project", p.ID)
	}
	w := domain.WaitOf(t)
	if w == nil {
		return t, nil
	}
	why := "cleared by " + sc.Actor
	if p.Reason != "" {
		why += ": " + p.Reason
	}
	return c.ClearWait(ctx, t, w, why)
}

// Waiting is every open task or step with a wait, in project (empty: all).
func (c *Service) Waiting(ctx context.Context, project string) ([]domain.Ticket, error) {
	return workflow.Waiting(func(k domain.Kind) ([]domain.Ticket, error) {
		return c.Store.List(ctx, store.Filter{Project: project, Kind: k, Status: domain.StatusOpen, Limit: math.MaxInt32})
	})
}

// ClearWait removes the wait, notes why on the ticket and, with resume,
// pre-assigns it to the session that parked it while that is open and
// idle. A busy one leaves the ticket in its pool (JOB-120).
func (c *Service) ClearWait(ctx context.Context, t domain.Ticket, w *domain.Wait, why string) (domain.Ticket, error) {
	// The cleared wait and its comment must be visible together (JOB-39).
	u := store.Update{Comment: fmt.Sprintf("Wait (%s) ended: %s", w.Reason, why)}
	if w.TimedOut && slices.Contains(t.Labels, needsHumanLabel) {
		u.RemoveLabels = []string{needsHumanLabel}
	}
	if w.Resume && w.Session != "" && t.Holder == "" {
		holder, busy := workflow.TicketSource(c.Store.Get).ResumeHolder(ctx, w.Session, func() ([]domain.Ticket, error) {
			return c.Store.List(ctx, store.Filter{Holder: w.Session, Status: domain.StatusInProgress, Limit: 1})
		})
		switch {
		case holder != "":
			u.Holder = &holder
		case busy != "":
			u.Comment += fmt.Sprintf("\n\nSession %s is busy on %s, so this goes back to pool %s for any idle session.", w.Session, busy, t.Pool)
		}
	}
	t, err := c.WriteWait(ctx, "controller", t, nil, u)
	if err != nil {
		return t, err
	}
	c.Log.InfoContext(ctx, "wait cleared", "ticket", t.ID, "why", why)
	return t, nil
}

// ApplyWait writes at the snapshot's revision. If the wait was cleared or
// replaced meanwhile, the next pass evaluates the current wait (JOB-144).
func (c *Live) ApplyWait(ctx context.Context, t domain.Ticket, w *domain.Wait, d workflow.Decision) error {
	if d.Clear {
		_, err := c.ClearWait(ctx, t, w, d.Why)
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
		if t, err = c.WriteWait(ctx, "controller", t, &d.Wait, store.Update{}); err != nil {
			return err
		}
	}
	if d.TimedOut {
		w = &d.Wait
		if _, err := c.Store.Update(ctx, "controller", t.ID, store.Update{AddLabels: []string{needsHumanLabel}}); err != nil {
			return err
		}
		owner := cmp.Or(w.Owner, "unset")
		_, _ = store.AddComment(ctx, c.Store, "controller", t.ID, fmt.Sprintf("Wait (%s) passed its timeout %s; owner %s. Clear it with `jobshop wait clear %s`.", w.Reason, w.Timeout.Format(time.RFC3339), owner, t.ID))
		c.Log.WarnContext(ctx, "wait timed out", "ticket", t.ID, "reason", w.Reason, "owner", w.Owner)
		c.HoldChat(ctx, t.ID)
	}
	return errors.Join(errs...)
}

// WaitHost connects the wait pump to ticket snapshots and revision-checked writes.
func (c *Live) WaitHost(src workflow.Source, issues workflow.LinearSource, replies workflow.ReplySource) workflow.WaitHost {
	tickets := workflow.TicketSource(c.Store.Get)
	return workflow.WaitHost{
		Clock: c.Clock, Log: c.Log, Every: c.waitEvery,
		List:  func(ctx context.Context) ([]domain.Ticket, error) { return c.Waiting(ctx, "") },
		Apply: c.ApplyWait,
		Sources: workflow.Sources{
			GitHub:    src,
			Linear:    issues,
			Trackers:  c.Trackers,
			Runs:      tickets,
			Questions: tickets,
			Replies:   replies,
			Commit:    c.Commit,
		},
	}
}

// WakeQuestionClosed wakes the waits on question t once it is closed, by
// whichever path closed it (JOB-202). Any other ticket is ignored.
func (c *Service) WakeQuestionClosed(t domain.Ticket) {
	if t.Kind != domain.KindMessage || t.Status != domain.StatusClosed {
		return
	}
	if _, ok := question.Of(t); ok {
		c.Wakes.Subjects(workflow.QuestionSubject(t.ID))
	}
}
