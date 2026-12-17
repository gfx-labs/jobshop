package control

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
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
	reportMetaPack     = conversation.ReportPack
	resolutionAnswered = question.Resolution
	answerTitlePrefix  = question.AnswerTitlePrefix
	// maxFindings bounds the findings kept in fields.changes; the full text is
	// also a comment on the reviewer's ticket.
	maxFindings = 16000
)

// questionMeta is meta.question on a question ticket.
type questionMeta = question.Meta

func reportOf(t domain.Ticket) (conversation.Report, bool) { return conversation.ReportOf(t) }

// questionOf is meta.question of a question ticket.
func questionOf(t domain.Ticket) (questionMeta, bool) { return question.Of(t) }

// report records progress, files any question and parks the ticket if requested.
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

// Request changes (JOB-98). A reviewing step closes request_changes with
// its findings; the store closes it and, in the same transaction, counts
// a review round, reopens it behind the step it reviews and reopens that
// step with the findings in fields.changes. Past the reviewer's round cap
// the reviewer stays closed and checkRun moves the run to needs_human.

// requestChangesTarget is the closed step of t's run that a
// request_changes close of t reopens.
func (c *Controller) requestChangesTarget(ctx context.Context, cfg *config.Config, t domain.Ticket, findings string) (domain.Ticket, error) {
	if t.Kind != domain.KindStep || t.ParentID == "" {
		return domain.Ticket{}, fmt.Errorf("%w: request_changes is for workflow steps; %s is a %s", domain.ErrInvalid, t.ID, t.Kind)
	}
	if t.Status == domain.StatusClosed {
		return domain.Ticket{}, fmt.Errorf("%w: %s", domain.ErrClosed, t.ID)
	}
	if strings.TrimSpace(findings) == "" {
		return domain.Ticket{}, fmt.Errorf("%w: request_changes needs the findings: --comment \"<findings>\"", domain.ErrInvalid)
	}
	sf, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil {
		return domain.Ticket{}, err
	}
	name := sf.OnRequestChanges
	if name == "" {
		name = c.configTarget(ctx, cfg, t.ParentID, sf)
	}
	if name == "" {
		return domain.Ticket{}, fmt.Errorf("%w: step %s has no step to send changes to (set on_request_changes in the workflow)", domain.ErrInvalid, sf.Step)
	}
	steps, err := store.Children(ctx, c.store, t.ParentID)
	if err != nil {
		return domain.Ticket{}, err
	}
	for _, s := range steps {
		f, err := domain.DecodeFields[domain.StepFields](s)
		if err != nil || f.Step != name {
			continue
		}
		if s.Status != domain.StatusClosed {
			return domain.Ticket{}, fmt.Errorf("%w: step %s is %s; request_changes reopens a finished step", domain.ErrInvalid, name, s.Status)
		}
		return s, nil
	}
	return domain.Ticket{}, fmt.Errorf("%w: run %s has no step %q", domain.ErrInvalid, t.ParentID, name)
}

// configTarget reads the target from cfg for a run
// started before steps recorded on_request_changes.
func (c *Controller) configTarget(ctx context.Context, cfg *config.Config, runID string, sf domain.StepFields) string {
	run, err := c.store.Get(ctx, runID)
	if err != nil {
		return ""
	}
	rf, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil {
		return ""
	}
	w, ok := cfg.Workflows[rf.Workflow]
	if !ok || sf.Index >= len(w.Steps) || w.Steps[sf.Index].ID != sf.Step {
		return ""
	}
	return w.RequestChangesTarget(sf.Index)
}

// closeRequestChanges is close for resolution request_changes: the close
// and the reopen of the reviewed step in one store write, then the
// retry-pool move and the review-finding learning.
func (c *Controller) closeRequestChanges(ctx context.Context, cfg *config.Config, sc scope, id string, cl *store.Claim, findings string) (domain.Ticket, error) {
	cur, err := c.store.Get(ctx, id)
	if err != nil {
		return domain.Ticket{}, err
	}
	target, err := c.requestChangesTarget(ctx, cfg, cur, findings)
	if err != nil {
		return domain.Ticket{}, err
	}
	findings = strings.TrimSpace(findings)
	kept := findings
	if len(kept) > maxFindings {
		kept = strings.ToValidUTF8(kept[:maxFindings], "") + " [truncated; full text on " + id + "]"
	}
	if _, err := store.AddComment(ctx, c.store, sc.actor, id, "Changes requested:\n\n"+findings); err != nil {
		return domain.Ticket{}, err
	}
	t, err := c.store.Release(ctx, sc.actor, id, cl, store.Outcome{Close: domain.ResolutionRequestChanges, Reopen: target.ID, Note: kept})
	if err != nil {
		return domain.Ticket{}, err
	}
	if t.Status == domain.StatusClosed {
		// Over the round cap: nothing reopened; reconcileRun escalates.
		c.log.WarnContext(ctx, "review round limit reached", "step", id, "run", t.ParentID)
		return t, nil
	}
	if target, err = c.store.Get(ctx, target.ID); err == nil {
		c.escalatePool(ctx, cfg, &target, "changes requested by "+id)
		c.record(ctx, domain.LearningCorrection, target, knowledge.ReviewFindingPrefix+knowledge.StepName(ctx, c.store, target)+": "+findings, "")
	}
	c.log.InfoContext(ctx, "changes requested", "step", id, "reopened", target.ID, "run", t.ParentID)
	return t, nil
}
