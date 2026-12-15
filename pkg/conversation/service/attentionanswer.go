package service

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// attentionActions describes an item's choices (pkg/conversation/attention).
// It only reads, so supervisor reads cannot mutate work.
func (c *Service) attentionActions(ctx context.Context, it rpc.AttentionItem) []attention.Action {
	return attention.Actions(ctx, c.Source(nil), it)
}

// executeAttention uses the validated operator identity for every action.
func (c *Service) executeAttention(ctx context.Context, sc rpc.Whoami, a attention.Action, note string) error {
	var err error
	switch a.Verb {
	case attention.VerbQuestion:
		_, err = c.AnswerQuestion(ctx, sc, rpc.AnswerParams{ID: a.Target, Option: a.Option.ID, Text: note})
	case attention.VerbDecision:
		_, err = c.DecisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: a.Target, Action: a.Step})
	case attention.VerbResume:
		_, err = c.Workflow.RunResume(ctx, sc, rpc.RunResumeParams{ID: a.Target, Step: a.Step})
	case attention.VerbCancel:
		_, err = c.Workflow.RunCancel(ctx, sc, rpc.RunCancelParams{ID: a.Target})
	case attention.VerbUnquarantine:
		_, err = c.Workflow.PoolUnquarantine(ctx, sc, rpc.PoolParams{Pool: a.Target})
	case attention.VerbProbe:
		err = c.Workflow.ProbeNow(a.Target, c.Now())
	case attention.VerbClear:
		_, err = c.Workflow.WaitClear(ctx, sc, rpc.WaitClearParams{ID: a.Target, Reason: "operator decision"})
	case attention.VerbGuard:
		_, err = c.CloseTicket(ctx, c.Config(), sc, rpc.CloseParams{ID: a.Target, Resolution: a.Step})
	case attention.VerbExtend:
		current, getErr := c.Store.Get(ctx, a.Target)
		if getErr != nil {
			return getErr
		}
		w := domain.WaitOf(current)
		if w == nil {
			return fmt.Errorf("%w: wait already cleared", domain.ErrConflict)
		}
		w.Timeout, w.TimedOut = c.Now().Add(time.Hour), false
		fields, fieldErr := c.Workflow.WithWait(current, w)
		if fieldErr != nil {
			return fieldErr
		}
		_, err = c.Store.Update(ctx, sc.Actor, current.ID, store.Update{Fields: fields, IfRevision: current.Revision})
		if err == nil {
			err = store.RemoveLabel(ctx, c.Store, sc.Actor, current.ID, attention.NeedsHumanLabel)
		}
	}
	return err
}

// AttentionAnswer rechecks the current choices before applying an operator's answer.
func (c *Service) AttentionAnswer(ctx context.Context, sc rpc.Whoami, p rpc.AttentionAnswerParams) (any, error) {
	if err := c.RequireGrant(sc, "attention-answer", "attention answer"); err != nil {
		return nil, err
	}
	if len(p.Note) > 32<<10 {
		return nil, fmt.Errorf("%w: note is too long", domain.ErrInvalid)
	}
	items, err := c.AttentionItems(ctx, c.Config())
	if err != nil {
		return nil, err
	}
	index := slices.IndexFunc(items, func(it rpc.AttentionItem) bool { return it.Kind == p.Kind && it.ID == p.ID })
	if index < 0 {
		return nil, fmt.Errorf("%w: item is no longer waiting", domain.ErrConflict)
	}
	it := items[index]
	if !sc.Admin && it.Project != sc.Project {
		return nil, forbidden("attention item is outside this session's project")
	}
	actions := c.attentionActions(ctx, it)
	choice := slices.IndexFunc(actions, func(a attention.Action) bool { return a.Option.ID == p.Option })
	if choice < 0 {
		return nil, fmt.Errorf("%w: unknown option", domain.ErrInvalid)
	}
	a := actions[choice]
	if p.ExpectedTitle != "" && p.ExpectedTitle != a.Option.Title {
		return nil, fmt.Errorf("%w: choices changed, refresh before answering", domain.ErrConflict)
	}
	if !sc.Admin {
		sc.Actor = c.chatAnswerFrom(ctx, sc)
	}
	admin := rpc.Whoami{Admin: true, Actor: sc.Actor}
	res, chatErr := c.ensureAttentionChat(ctx, c.Config(), it, "", false)
	if err := c.executeAttention(ctx, admin, a, p.Note); err != nil {
		return nil, err
	}
	if chatErr == nil && res.Session != "" && a.Verb != attention.VerbKeep {
		c.humanWrote(ctx, res.Session)
		c.resumeSession(ctx, res.Session)
		_, err = c.SessionSend(ctx, admin, rpc.SessionSendParams{ID: res.Session, Text: fmt.Sprintf("Chose option %d: %s\n%s", p.Option, a.Option.Title, p.Note)})
		if err != nil {
			c.Log.WarnContext(ctx, "attention follow-up", "session", res.Session, "err", err)
		}
	}
	if t, err := c.Store.Get(ctx, it.ID); err == nil && t.Kind != domain.KindSession {
		if _, err := store.AddComment(ctx, c.Store, sc.Actor, t.ID, fmt.Sprintf("Attention answer: %s. %s", a.Option.Title, p.Note)); err != nil {
			c.Log.WarnContext(ctx, "record attention answer", "ticket", t.ID, "err", err)
		}
	}
	return res, nil
}
