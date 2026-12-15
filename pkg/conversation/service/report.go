package service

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
// Report may carry a question for a human, filed as a needs-human message
// with meta.question; the gateway opens a thread for it and a reply is
// delivered to the asking session through question.answer.

const (
	reportMetaPack = conversation.ReportPack
	// The question ticket's content lives in pkg/conversation/question (JOB-147).
	resolutionAnswered = question.Resolution
	answerTitlePrefix  = question.AnswerTitlePrefix
)

// questionMeta is meta.question on a question ticket.
type questionMeta = question.Meta

// Report records progress, files any question and parks the ticket if requested.
func (c *Service) Report(ctx context.Context, sc rpc.Whoami, p rpc.ReportParams) (any, error) {
	if err := conversation.CheckReport(p, c.Now()); err != nil {
		return nil, err
	}
	id, err := c.Reports.Current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.Admin {
		if _, err := c.Reports.HeldClaim(ctx, sc, id); err != nil {
			return nil, err
		}
	}
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	texts, err := conversation.PrepareReport(t, &p)
	if err != nil {
		return nil, err
	}
	c.RedactWrite(sc, "report on", id, texts...)
	var res rpc.ReportResult
	rm := conversation.NewReport(p, sc.Actor, c.Now())
	if strings.TrimSpace(p.Question) != "" {
		comments, _ := store.Comments(ctx, c.Store, t.ID)
		draft, err := conversation.NewQuestion(t, question.Asker{Session: sc.Session, Actor: sc.Actor}, p, comments)
		if err != nil {
			return nil, err
		}
		qt, err := store.Create(ctx, c.Store, sc.Actor, draft)
		if err != nil {
			return nil, err
		}
		res.Question = &qt
		rm.Question = qt.ID
		if qm, ok := questionOf(qt); ok {
			c.threadQuestion(ctx, qt, qm)
		}
	}
	if t, err = c.SetPackMeta(ctx, sc.Actor, id, reportMetaPack, rm); err != nil {
		return nil, err
	}
	if _, err := store.AddComment(ctx, c.Store, sc.Actor, id, rm.Comment(p.Question)); err != nil {
		return nil, err
	}
	// The blocked label is what the scan signal and the planner see.
	has := slices.Contains(t.Labels, c.Reports.BlockedLabel)
	switch {
	case p.State == rpc.ReportBlocked && !has:
		err = store.AddLabel(ctx, c.Store, sc.Actor, id, c.Reports.BlockedLabel)
	case p.State != rpc.ReportBlocked && has:
		err = store.RemoveLabel(ctx, c.Store, sc.Actor, id, c.Reports.BlockedLabel)
	}
	if err != nil {
		return nil, err
	}
	if p.Wait && res.Question != nil {
		// Park on the answer. A held ticket is released as a deferral and
		// comes back to this session when the question closes (JOB-202).
		if _, err := c.Workflow.WaitAdd(ctx, sc, rm.Wait(id)); err != nil {
			return nil, err
		}
	}
	if p.Until != nil && !sc.Admin {
		// Waiting until a time hands the ticket back deferred, as release --until.
		cl, err := c.Reports.HeldClaim(ctx, sc, id)
		if err != nil {
			return nil, err
		}
		if _, err := c.Store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: "waiting: " + rm.Note, Until: *p.Until}); err != nil {
			return nil, err
		}
	}
	if res.Ticket, err = c.Store.Get(ctx, id); err != nil {
		return nil, err
	}
	return res, nil
}

func reportOf(t domain.Ticket) (conversation.Report, bool) { return conversation.ReportOf(t) }

// questionOf is meta.question of a question ticket.
func questionOf(t domain.Ticket) (questionMeta, bool) { return question.Of(t) }

// AnswerQuestion delivers a human's answer: a message to the asking
// session when it is still open, a comment on the asked ticket (so a new
// session sees it), a waiting defer lifted, and the question closed.
//
// A pool with the question-answer grant may answer too (JOB-52): its
// question chat relays the operator's answer, recorded as from the
// operator, and then follows the asker's reaction.
func (c *Service) AnswerQuestion(ctx context.Context, sc rpc.Whoami, p rpc.AnswerParams) (any, error) {
	if err := c.RequireGrant(sc, GrantQuestionAnswer, "answer"); err != nil {
		return nil, err
	}
	text := strings.TrimSpace(p.Text)
	if text == "" && p.Option == 0 {
		return nil, fmt.Errorf("%w: answer text is required", domain.ErrInvalid)
	}
	qt, err := c.Store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	qm, text, err := question.Answer(qt, p.Option, text)
	if err != nil {
		return nil, err
	}
	from := sc.Actor
	switch {
	case !sc.Admin:
		// A session cannot name someone else as the answerer.
		if qt.Project != sc.Project {
			return nil, forbidden("question %s is in project %s, not %s", qt.ID, qt.Project, sc.Project)
		}
		from = c.chatAnswerFrom(ctx, sc)
	case p.From != "":
		from = p.From
	}
	res := rpc.AnswerResult{}
	c.Reports.RecordAnswer(ctx, qt, qm.Ticket, from, text)
	if _, err := store.AddComment(ctx, c.Store, sc.Actor, qt.ID, "answer from "+from+": "+text); err != nil {
		return nil, err
	}
	if _, err := store.AddComment(ctx, c.Store, sc.Actor, qm.Ticket, fmt.Sprintf("answer to question %s from %s: %s", qt.ID, from, text)); err != nil {
		return nil, err
	}
	if qm.Session != "" {
		if s, err := c.Store.Get(ctx, qm.Session); err == nil && s.Status != domain.StatusClosed {
			m, err := c.Sessions.Notify(ctx, sc.Actor, store.NewTicket{
				Project: s.Project, Title: fmt.Sprintf(answerTitlePrefix+"%s on %s", qt.ID, qm.Ticket), Body: text,
			}, domain.MessageFields{To: s.ID, From: from})
			if err != nil {
				return nil, err
			}
			res.Message = &m
		}
	}
	if t, err := c.Store.Get(ctx, qm.Ticket); err == nil && t.Status != domain.StatusClosed {
		if rm, ok := reportOf(t); ok && rm.Question == qt.ID {
			rm = conversation.Report{State: rpc.ReportProgress, Note: "question " + qt.ID + " answered", By: sc.Actor, At: c.Now().UTC()}
			if _, err := c.SetPackMeta(ctx, sc.Actor, t.ID, reportMetaPack, rm); err != nil {
				return nil, err
			}
			if slices.Contains(t.Labels, c.Reports.BlockedLabel) {
				if err := store.RemoveLabel(ctx, c.Store, sc.Actor, t.ID, c.Reports.BlockedLabel); err != nil {
					return nil, err
				}
			}
		}
		if t.Status == domain.StatusOpen && t.DeferUntil.After(c.Now()) {
			now := c.Now()
			if _, err := c.Store.Update(ctx, sc.Actor, t.ID, store.Update{DeferUntil: &now}); err != nil {
				return nil, err
			}
		}
	}
	if res.Question, err = store.Close(ctx, c.Store, sc.Actor, qt.ID, nil, resolutionAnswered); err != nil {
		return nil, err
	}
	c.Reports.Unblock(ctx, qt)
	c.Reports.WakeQuestionClosed(res.Question)
	if !sc.Admin {
		c.followAnswer(ctx, sc.Session, qt, qm, res.Message)
	}
	return res, nil
}
