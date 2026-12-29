package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Escalation (#90). The store counts step failures inside the failing
// transaction and closes a step failed at its retry limit. The controller
// then moves the run to needs_human and files one escalation task in the
// workflow's escalate_pool. Both happen on the triggering call and on
// every tick, so a crash between the two writes is repaired.

const (
	// runMetaPack holds the escalation ticket's link to its run.
	runMetaPack = domain.MetaRun
	// escalationComments is how many recent comments per step the escalation
	// ticket body carries.
	escalationComments = 3
	// escalationKeyPrefix starts every escalation chat session key.
	escalationKeyPrefix = conversation.EscalationPrefix
)

// escalationMeta is meta.escalation.
type escalationMeta = conversation.Escalation

func escalationOf(t domain.Ticket) (escalationMeta, bool) { return conversation.EscalationOf(t) }

// holdTicket reports whether t is a hold that wants an escalation chat.
func holdTicket(t domain.Ticket) bool { return conversation.Hold(t) }

// escalateRun sets needs_human and files the escalation ticket when a step
// of a running run is exhausted. Serialized with other run state changes.
// It reports whether the run needs a human.
func (c *Controller) escalateRun(ctx context.Context, cfg *config.Config, runID string) bool {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	run, f, err := c.loadRun(ctx, runID)
	if err != nil || run.Kind != domain.KindRun || run.Status == domain.StatusClosed {
		return false
	}
	if f.State == domain.RunNeedsHuman {
		// Already escalated; the ticket may still be missing after a crash.
		c.ensureEscalation(ctx, cfg, run, f)
		return true
	}
	if f.State != domain.RunRunning {
		return false
	}
	steps, err := store.Children(ctx, c.store, runID)
	if err != nil {
		return false
	}
	failed := slices.IndexFunc(steps, domain.StepExhausted)
	if failed < 0 {
		return false
	}
	f.Escalations++
	if run, err = c.setRunState(ctx, "controller", run, f, domain.RunNeedsHuman, ""); err != nil {
		c.log.ErrorContext(ctx, "run needs_human", "run", runID, "err", err)
		return false
	}
	f.State = domain.RunNeedsHuman
	c.log.WarnContext(ctx, "run needs a human", "run", runID, "workflow", f.Workflow, "step", steps[failed].ID)
	c.ensureEscalation(ctx, cfg, run, f)
	return true
}

// ensureEscalation creates the escalation ticket for the run's current
// needs_human episode unless it exists, so retries after a crash and
// repeated sweeps file exactly one.
func (c *Controller) ensureEscalation(ctx context.Context, cfg *config.Config, run domain.Ticket, f domain.RunFields) {
	key := fmt.Sprintf("%s/%d", run.ID, f.Escalations)
	seen, err := c.store.List(ctx, store.Filter{MetaPack: runMetaPack, MetaKey: "escalation", MetaValue: key, Limit: 1})
	if err != nil || len(seen) > 0 {
		return
	}
	pool := cfg.Workflows[f.Workflow].EscalatePool
	body, reason, err := c.escalationBody(ctx, cfg, run, f)
	if err != nil {
		c.log.ErrorContext(ctx, "escalation body", "run", run.ID, "err", err)
		return
	}
	meta := domain.MetaMap(run.Meta)
	meta[runMetaPack], _ = json.Marshal(map[string]string{"id": run.ID, "workflow": f.Workflow, "escalation": key})
	mb, err := json.Marshal(meta)
	if err != nil {
		return
	}
	prio := 1
	t, err := store.Create(ctx, c.store, "controller", store.NewTicket{
		Project: run.Project, Kind: domain.KindTask, Title: "Escalate run " + run.ID,
		Body: body, Priority: &prio, Pool: pool, Labels: []string{attention.NeedsHumanLabel}, Meta: mb,
	})
	if err != nil {
		c.log.ErrorContext(ctx, "create escalation", "run", run.ID, "err", err)
		return
	}
	c.log.InfoContext(ctx, "escalation filed", "run", run.ID, "ticket", t.ID, "pool", pool)
	c.record(ctx, domain.LearningFailure, run, fmt.Sprintf("run %s (workflow %s) escalated to a human: %s (escalation %s)", run.ID, f.Workflow, reason, t.ID), "")
	c.ensureEscalationChat(ctx, cfg, t)
	// An earlier round of this run is replaced by the new one (JOB-195).
	c.settleEscalations(ctx, run.ID)
}

// The escalation ticket and learning summary use the same snapshot of the steps.
func (c *Controller) escalationBody(ctx context.Context, cfg *config.Config, run domain.Ticket, f domain.RunFields) (body, reason string, err error) {
	steps, err := store.Children(ctx, c.store, run.ID)
	if err != nil {
		return "", "", err
	}
	reason = conversation.Reason(f.HookError, steps)
	var b strings.Builder
	fmt.Fprintf(&b, "Run %s (workflow %s) needs a human: %s.\n", run.ID, f.Workflow, reason)
	if len(f.Vars) > 0 {
		fmt.Fprintf(&b, "Vars: %v\n", f.Vars)
	}
	fmt.Fprintf(&b, "Inspect with `jobshop run show %s`; after fixing the blocker, `jobshop run resume %s`.\n", run.ID, run.ID)
	if f.Automation != nil {
		// Legacy full-manifest pins also differ here, which is right: a
		// repin moves them to the run pin.
		// A workflow that follows the live callbacks is moved by the
		// controller and needs no repin (JOB-188).
		if pin := cfg.HookRunPins[f.Workflow]; pin != "" && pin != f.Automation.Digest && !hooks.FollowsLive(cfg, f.Workflow) {
			fmt.Fprintf(&b, "The run's pinned callbacks no longer match the loaded configuration (a deploy or reload changed them). To continue it under the live callbacks, `jobshop run resume %s --repin` on the admin socket; or cancel it.\n", run.ID)
		}
	}
	for _, s := range steps {
		sf, err := domain.DecodeFields[domain.StepFields](s)
		if err != nil {
			return "", "", err
		}
		res := s.Resolution
		if res == "" {
			res = string(s.Status)
		}
		// Controller-run steps have no ticket pool, so no session claims
		// them (#396); name what runs them instead of an empty pool (#669).
		where := "pool " + s.Pool
		if s.Pool == "" && sf.Type != "" {
			where = sf.Type + " step, run by the controller"
		}
		fmt.Fprintf(&b, "\n## Step %d %s (%s, %s): %s, failures %d/%d", sf.Index, sf.Step, s.ID, where, res, sf.Failures, sf.Retries)
		if sf.ReviewRounds > 0 {
			fmt.Fprintf(&b, ", review rounds %d/%d", sf.ReviewRounds, sf.ReviewRoundLimit())
		}
		b.WriteString("\n")
		comments, err := store.Comments(ctx, c.store, s.ID)
		if err != nil {
			return "", "", err
		}
		if len(comments) > escalationComments {
			comments = comments[len(comments)-escalationComments:]
		}
		for _, cm := range comments {
			body := cm.Body
			if len(body) > promptCommentSize {
				body = body[:promptCommentSize] + " [truncated]"
			}
			fmt.Fprintf(&b, "- [%s] %s: %s\n", cm.CreatedAt.UTC().Format("2006-01-02 15:04"), cm.Author, body)
		}
	}
	return b.String(), reason, nil
}

// Escalation chat (#379). The rules (which holds get a chat, the cause
// and prompt, the meta.escalation shape) are in pkg/conversation
// (JOB-147). This file opens the session, writes meta.escalation with a
// conditional update, so a restart or a repeated sweep never opens a
// second chat, and sends the final message when the ticket closes.

// escalationChat returns the chat pool and the rendered prompt for hold
// ticket t, or ok false when t gets no chat: no policy for its cause, or
// a pool quarantine of the chat pool itself.
func (c *Controller) escalationChat(ctx context.Context, cfg *config.Config, t domain.Ticket) (pool, prompt string, x conversation.Cause, ok bool) {
	x = conversation.ClassifyHold(ctx, c.store, t)
	pool, prompt, ok, err := conversation.Policy(cfg, t, x)
	if err != nil {
		c.log.WarnContext(ctx, "escalation prompt", "ticket", t.ID, "cause", x.Kind, "err", err)
		return "", "", x, false
	}
	return pool, prompt, x, ok
}

// updateEscalationMeta reads ticket id, lets fn change its
// meta.escalation, and writes it conditional on the revision read,
// retrying on conflicts. fn returning errSkipEscalation ends without a
// write.
func (c *Controller) updateEscalationMeta(ctx context.Context, id string, fn func(t domain.Ticket, e *escalationMeta, ok bool) error) (domain.Ticket, error) {
	return c.editMeta(ctx, "controller", id, func(t domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		e, ok := escalationOf(t)
		if err := fn(t, &e, ok); err != nil {
			return false, err
		}
		b, err := json.Marshal(e)
		m[domain.MetaEscalation] = b
		return true, err
	})
}

var errSkipEscalation = errors.New("skip")

// ensureEscalationChat opens the chat for open hold ticket t unless it
// has one. The key is recorded before the first send, so a crash between
// the two resends to the same keyed session, and the prompt goes only to
// a session this call started.
func (c *Controller) ensureEscalationChat(ctx context.Context, cfg *config.Config, t domain.Ticket) {
	if t.Status == domain.StatusClosed || !holdTicket(t) {
		return
	}
	if e, ok := escalationOf(t); ok && e.Session != "" {
		return
	}
	pool, prompt, cause, ok := c.escalationChat(ctx, cfg, t)
	if !ok {
		return
	}
	key := escalationKeyPrefix + t.ID
	cur, err := c.updateEscalationMeta(ctx, t.ID, func(_ domain.Ticket, e *escalationMeta, ok bool) error {
		if ok {
			return errSkipEscalation
		}
		*e = escalationMeta{Key: key, Pool: pool, Cause: cause.Kind, Held: cause.Held}
		return nil
	})
	if err != nil && !errors.Is(err, errSkipEscalation) {
		c.log.WarnContext(ctx, "record escalation chat", "ticket", t.ID, "err", err)
		return
	}
	e, _ := escalationOf(cur)
	if e.Session != "" {
		return
	}
	sc := scope{admin: true, actor: "controller"}
	sess, started, err := c.keyedSession(ctx, cfg, sc, e.Pool, e.Key)
	if err != nil {
		c.log.WarnContext(ctx, "escalation chat session", "ticket", t.ID, "pool", e.Pool, "err", err)
		return
	}
	if started {
		// The pack prompt is context for the model, not a visible message:
		// the session's first visible turn is its own summary.
		if err := c.sendMessage(ctx, sess, "", prompt); err != nil {
			c.log.WarnContext(ctx, "escalation chat prompt", "ticket", t.ID, "err", err)
			return
		}
	}
	_, err = c.updateEscalationMeta(ctx, t.ID, func(_ domain.Ticket, e *escalationMeta, _ bool) error {
		e.Session = sess.ID
		return nil
	})
	if err != nil {
		c.log.WarnContext(ctx, "record escalation session", "ticket", t.ID, "err", err)
		return
	}
	c.log.InfoContext(ctx, "escalation chat opened", "ticket", t.ID, "session", sess.ID, "key", e.Key)
}

// escalationClosed sends the final message once ticket t closed.
func (c *Controller) escalationClosed(ctx context.Context, t domain.Ticket) {
	e, ok := escalationOf(t)
	if !ok || e.Final || e.Session == "" || t.Status != domain.StatusClosed {
		return
	}
	if _, fields, err := c.loadSession(ctx, e.Session); err == nil && fields.Named {
		return // A converted chat has an independent lifecycle.
	}
	var sent escalationMeta
	cur, err := c.updateEscalationMeta(ctx, t.ID, func(t domain.Ticket, e *escalationMeta, ok bool) error {
		if !ok || e.Final || t.Status != domain.StatusClosed {
			return errSkipEscalation
		}
		e.Final = true
		sent = *e
		return nil
	})
	if err != nil {
		if !errors.Is(err, errSkipEscalation) {
			c.log.WarnContext(ctx, "escalation final", "ticket", t.ID, "err", err)
		}
		return
	}
	sess, err := c.openSessionTicket(ctx, sent.Session)
	if err != nil {
		return // the chat already ended
	}
	msg := conversation.FinalMessage(t.ID, cur.Resolution)
	if err := c.sendMessage(ctx, sess, msg, ""); err != nil {
		c.log.WarnContext(ctx, "escalation final", "ticket", t.ID, "err", err)
	}
}

// escalationSettled reports whether the escalation chat for ticket id can
// close: the ticket closed and its final message went out (JOB-238).
func (c *Controller) escalationSettled(ctx context.Context, id string) bool {
	t, err := c.store.Get(ctx, id)
	if err != nil || t.Status != domain.StatusClosed {
		return false
	}
	e, ok := escalationOf(t)
	return !ok || e.Final
}

// holdChat opens the chat for ticket id after something put it on hold (a
// needs-human label, a guard ask, a wait timeout). The sweep retries what
// fails here.
func (c *Controller) holdChat(ctx context.Context, id string) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return
	}
	c.ensureEscalationChat(ctx, c.config(), t)
}

// sweepEscalationChats repairs chats on every tick: open hold tickets
// without a session get one, and closed ones get their final message.
func (c *Controller) sweepEscalationChats(ctx context.Context, cfg *config.Config) {
	if c.draining.Load() || !conversation.Configured(cfg) {
		return
	}
	for _, st := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
		ts, err := c.store.List(ctx, store.Filter{Label: attention.NeedsHumanLabel, Status: st})
		if err != nil {
			return
		}
		for _, t := range ts {
			c.ensureEscalationChat(ctx, cfg, t)
		}
	}
	// Recently closed escalations that still owe a final message.
	ts, err := c.store.List(ctx, store.Filter{Label: attention.NeedsHumanLabel, Status: domain.StatusClosed, Order: store.OrderNewest, Limit: 50})
	if err != nil {
		return
	}
	for _, t := range ts {
		c.escalationClosed(ctx, t)
	}
}
