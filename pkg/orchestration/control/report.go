package control

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Structured worker reports (#186). A session reports the state of the
// ticket it works on; the controller records it in meta.report, so
// triage and the planner read states instead of comment text. A
// report may carry a question for a human, filed as a needs-human message
// with meta.question; the gateway opens a thread for it and a reply is
// delivered to the asking session through question.answer.

const (
	reportMetaPack = conversation.ReportPack
	// The question ticket's content lives in pkg/conversation/question (JOB-147).
	resolutionAnswered = question.Resolution
	answerTitlePrefix  = question.AnswerTitlePrefix
	questionTo         = question.To
)

// questionMeta is meta.question on a question ticket.
type questionMeta = question.Meta

func (c *Controller) report(ctx context.Context, sc scope, p rpc.ReportParams) (any, error) {
	if err := conversation.CheckReport(p, c.now()); err != nil {
		return nil, err
	}
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.admin {
		if _, err := c.heldClaim(ctx, sc, id); err != nil {
			return nil, err
		}
	}
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	texts, err := conversation.PrepareReport(t, &p)
	if err != nil {
		return nil, err
	}
	c.redactWrite(sc, "report on", id, texts...)
	var res rpc.ReportResult
	rm := conversation.NewReport(p, sc.actor, c.now())
	if strings.TrimSpace(p.Question) != "" {
		comments, _ := store.Comments(ctx, c.store, t.ID)
		draft, err := conversation.NewQuestion(t, question.Asker{Session: sc.session, Actor: sc.actor}, p, comments)
		if err != nil {
			return nil, err
		}
		qt, err := store.Create(ctx, c.store, sc.actor, draft)
		if err != nil {
			return nil, err
		}
		res.Question = &qt
		rm.Question = qt.ID
		if qm, ok := questionOf(qt); ok {
			c.threadQuestion(ctx, qt, qm)
		}
	}
	if t, err = c.setPackMeta(ctx, sc.actor, id, reportMetaPack, rm); err != nil {
		return nil, err
	}
	if _, err := store.AddComment(ctx, c.store, sc.actor, id, rm.Comment(p.Question)); err != nil {
		return nil, err
	}
	// The blocked label is what the scan signal and the planner see.
	has := slices.Contains(t.Labels, blockedLabel)
	switch {
	case p.State == rpc.ReportBlocked && !has:
		err = store.AddLabel(ctx, c.store, sc.actor, id, blockedLabel)
	case p.State != rpc.ReportBlocked && has:
		err = store.RemoveLabel(ctx, c.store, sc.actor, id, blockedLabel)
	}
	if err != nil {
		return nil, err
	}
	if p.Wait && res.Question != nil {
		// Park on the answer. A held ticket is released as a deferral and
		// comes back to this session when the question closes (JOB-202).
		if _, err := c.waitAdd(ctx, sc, rm.Wait(id)); err != nil {
			return nil, err
		}
	}
	if p.Until != nil && !sc.admin {
		// Waiting until a time hands the ticket back deferred, as release --until.
		cl, err := c.heldClaim(ctx, sc, id)
		if err != nil {
			return nil, err
		}
		if _, err := c.store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: "waiting: " + rm.Note, Until: *p.Until}); err != nil {
			return nil, err
		}
	}
	if res.Ticket, err = c.store.Get(ctx, id); err != nil {
		return nil, err
	}
	return res, nil
}

func reportOf(t domain.Ticket) (conversation.Report, bool) { return conversation.ReportOf(t) }

// questionOf is meta.question of a question ticket.
func questionOf(t domain.Ticket) (questionMeta, bool) { return question.Of(t) }

// answerQuestion delivers a human's answer: a message to the asking
// session when it is still open, a comment on the asked ticket (so a new
// session sees it), a waiting defer lifted, and the question closed.
//
// A pool with the question-answer grant may answer too (JOB-52): its
// question chat relays the operator's answer, recorded as from the
// operator, and then follows the asker's reaction.
func (c *Controller) answerQuestion(ctx context.Context, sc scope, p rpc.AnswerParams) (any, error) {
	if err := c.requireGrant(sc, grantQuestionAnswer, "answer"); err != nil {
		return nil, err
	}
	text := strings.TrimSpace(p.Text)
	if text == "" && p.Option == 0 {
		return nil, fmt.Errorf("%w: answer text is required", domain.ErrInvalid)
	}
	qt, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	qm, text, err := question.Answer(qt, p.Option, text)
	if err != nil {
		return nil, err
	}
	from := sc.actor
	switch {
	case !sc.admin:
		// A session cannot name someone else as the answerer.
		if qt.Project != sc.project {
			return nil, forbidden("question %s is in project %s, not %s", qt.ID, qt.Project, sc.project)
		}
		from = c.chatAnswerFrom(ctx, sc)
	case p.From != "":
		from = p.From
	}
	res := rpc.AnswerResult{}
	c.recordAnswer(ctx, qt, qm.Ticket, from, text)
	if _, err := store.AddComment(ctx, c.store, sc.actor, qt.ID, "answer from "+from+": "+text); err != nil {
		return nil, err
	}
	if _, err := store.AddComment(ctx, c.store, sc.actor, qm.Ticket, fmt.Sprintf("answer to question %s from %s: %s", qt.ID, from, text)); err != nil {
		return nil, err
	}
	if qm.Session != "" {
		if s, err := c.store.Get(ctx, qm.Session); err == nil && s.Status != domain.StatusClosed {
			m, err := c.notifySession(ctx, sc.actor, store.NewTicket{
				Project: s.Project, Title: fmt.Sprintf(answerTitlePrefix+"%s on %s", qt.ID, qm.Ticket), Body: text,
			}, domain.MessageFields{To: s.ID, From: from})
			if err != nil {
				return nil, err
			}
			res.Message = &m
		}
	}
	if t, err := c.store.Get(ctx, qm.Ticket); err == nil && t.Status != domain.StatusClosed {
		if rm, ok := reportOf(t); ok && rm.Question == qt.ID {
			rm = conversation.Report{State: rpc.ReportProgress, Note: "question " + qt.ID + " answered", By: sc.actor, At: c.now().UTC()}
			if _, err := c.setPackMeta(ctx, sc.actor, t.ID, reportMetaPack, rm); err != nil {
				return nil, err
			}
			if slices.Contains(t.Labels, blockedLabel) {
				if err := store.RemoveLabel(ctx, c.store, sc.actor, t.ID, blockedLabel); err != nil {
					return nil, err
				}
			}
		}
		if t.Status == domain.StatusOpen && t.DeferUntil.After(c.now()) {
			now := c.now()
			if _, err := c.store.Update(ctx, sc.actor, t.ID, store.Update{DeferUntil: &now}); err != nil {
				return nil, err
			}
		}
	}
	if res.Question, err = store.Close(ctx, c.store, sc.actor, qt.ID, nil, resolutionAnswered); err != nil {
		return nil, err
	}
	c.linearSvc().Unblock(ctx, qt)
	c.wakeQuestionClosed(res.Question)
	if !sc.admin {
		c.followAnswer(ctx, sc.session, qt, qm, res.Message)
	}
	return res, nil
}
