package control

import (
	"context"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Learnings (#264). Agents record corrections, failures and workarounds
// with `jobshop learn`; the controller records the ones it sees itself
// (failed steps, review findings, escalations, answers, findings). They live
// in their own store table, so no pool ever claims them; the curator reads
// them with `jobshop learn list`.

func (c *Controller) learnAdd(ctx context.Context, sc scope, p rpc.LearnParams) (any, error) {
	if err := domain.CheckLearningKind(strings.TrimSpace(p.Kind), c.config().LearningKinds()); err != nil {
		return nil, err
	}
	l := domain.Learning{
		Kind: p.Kind, Summary: p.Summary, Fix: p.Fix, Scope: p.Scope, Ticket: p.Ticket,
		Session: sc.session, Source: domain.LearningSourceAgent,
	}
	if l.Ticket == "" && !sc.admin {
		// Default to the held ticket; holding none is fine.
		if id, err := c.current(ctx, sc, ""); err == nil {
			l.Ticket = id
		}
	}
	project := ""
	if l.Ticket != "" {
		t, err := c.store.Get(ctx, l.Ticket)
		if err != nil {
			return nil, err
		}
		project = t.Project
		if strings.TrimSpace(l.Scope) == "" {
			l.Scope = knowledge.TicketScope(ctx, c.store, t)
		}
	}
	c.redactWrite(sc, "learning for", l.Ticket, &l.Summary, &l.Fix)
	return knowledge.AddLearning(ctx, c.store, l, project)
}

func (c *Controller) learnList(ctx context.Context, _ scope, p rpc.LearnListParams) (any, error) {
	f := store.LearningFilter{Kind: p.Kind, Scope: p.Scope, Status: p.Status, Ticket: p.Ticket, DuplicateOf: p.DuplicateOf, Limit: p.Limit}
	if p.Since > 0 {
		f.Since = c.now().Add(-p.Since)
	}
	return knowledge.QueryLearnings(ctx, c.store, f)
}

// learnUpdate sets status and PR on learnings (#273), or marks them
// duplicates of an open one (JOB-199). Open to every session: the curator
// marks the PR it opened, the refinery or the next curate pass marks the
// outcome. A rejected learning must name its PR, so the curator can see
// what was turned down. A duplicate takes no outcome of its own: it can
// only be reopened, and applying or rejecting a group goes through the
// learning kept.
func (c *Controller) learnUpdate(ctx context.Context, _ scope, p rpc.LearnUpdateParams) (any, error) {
	update := knowledge.LearningUpdate{IDs: p.IDs, Status: p.Status, PR: p.PR, DuplicateOf: p.DuplicateOf}
	out, err := update.Plan(ctx, c.store)
	if err != nil {
		return nil, err
	}
	if p.DuplicateOf != 0 {
		return knowledge.MarkDuplicates(ctx, c.store, p.IDs, p.DuplicateOf)
	}
	for i, l := range out {
		u, err := knowledge.UpdateLearning(ctx, c.store, l.ID, l.Status, l.PR)
		if err != nil {
			return nil, err
		}
		out[i] = u
	}
	if p.Status == domain.LearningApplied {
		for _, group := range knowledge.MergedPRs(out) {
			if _, err := c.recordEdit(ctx, group.PR, group.IDs, p.MergedAt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// learnExpire sets expired on open learnings recorded before the cutoff
// that have no PR (JOB-198), so curator passes stop reading them. Admin
// only: it changes many records in one call. An expired learning is not
// deleted, recall still finds it, and `learn update --status open` reopens
// it.
func (c *Controller) learnExpire(ctx context.Context, sc scope, p rpc.LearnExpireParams) (any, error) {
	if err := requireAdmin(sc, "learn expire"); err != nil {
		return nil, err
	}
	if p.OlderThan <= 0 {
		return nil, fmt.Errorf("%w: learn expire needs --older-than, a positive duration", domain.ErrInvalid)
	}
	scopeName, _, err := knowledge.LearningFilters(p.Kind, p.Scope)
	if err != nil {
		return nil, err
	}
	ls, err := knowledge.ExpireLearnings(ctx, c.store, c.now().Add(-p.OlderThan), scopeName, p.Kind, nil)
	if err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "learnings expired", "count", len(ls), "older_than", p.OlderThan, "by", sc.actor)
	return rpc.LearnExpireResult{Expired: len(ls)}, nil
}

// record stores a controller learning about t. A failure only logs: a
// learning must never fail the action that caused it.
func (c *Controller) record(ctx context.Context, kind string, t domain.Ticket, summary, fix string) {
	l := knowledge.ControllerLearning(ctx, c.store, kind, t, summary, fix)
	if _, err := knowledge.AddLearning(ctx, c.store, l, t.Project); err != nil {
		c.log.ErrorContext(ctx, "record learning", "ticket", t.ID, "kind", kind, "err", err)
	}
}

func clip(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// recordStepFailure records a failed close or a release that counts as a
// step failure. reason is the release reason or the worker's last failed
// report note.
func (c *Controller) recordStepFailure(ctx context.Context, t domain.Ticket, how, reason string) {
	if t.Kind != domain.KindStep {
		return
	}
	s := knowledge.StepFailure(ctx, c.store, t, how, reason)
	c.record(ctx, domain.LearningFailure, t, s, "")
}

// failedReason is the note of the worker's last failed or dropped report.
func failedReason(t domain.Ticket) string {
	if rm, ok := reportOf(t); ok && (rm.State == rpc.ReportFailed || rm.State == rpc.ReportDropped) {
		return rm.Note
	}
	return ""
}

// recordReviewFinding records a resume of a finished step by a reviewer:
// the review found something the step should have done. The finding is
// the reviewer's last comment on its own ticket, when it holds one.
func (c *Controller) recordReviewFinding(ctx context.Context, sc scope, step domain.Ticket) {
	var id string
	if !sc.admin {
		if current, err := c.current(ctx, sc, ""); err == nil {
			id = current
		}
	}
	s := knowledge.ReviewFinding(ctx, c.store, step, id)
	c.record(ctx, domain.LearningCorrection, step, s, "")
}

// recordAnswer records a human's answer to a question as a correction.
func (c *Controller) recordAnswer(ctx context.Context, qt domain.Ticket, about, from, text string) {
	t, err := c.store.Get(ctx, about)
	if err != nil {
		t = qt
	}
	q := strings.TrimPrefix(qt.Title, "Question: ")
	c.record(ctx, domain.LearningCorrection, t, fmt.Sprintf("question %s on %s: %s", qt.ID, about, q), "answer from "+from+": "+text)
}

// meta.trigger keys a scan-fired run carries so its learning can be written
// when the run ends (JOB-224).
const (
	learnSignalKey  = "signal"
	learnSubjectKey = "subject"
	learnDetailKey  = "detail"
)

// recordRunFinding records the learning of a run a scan trigger fired for a
// finding, when the run needs a human. A triage run that closes done is
// routine and leaves no learning (JOB-224). The cause is the hook error or
// the exhausted step's failure note or last comment.
func (c *Controller) recordRunFinding(ctx context.Context, run domain.Ticket, f domain.RunFields) {
	signal := metaString(run.Meta, triggerPack, learnSignalKey)
	if signal == "" {
		return
	}
	subject := metaString(run.Meta, triggerPack, learnSubjectKey)
	s := fmt.Sprintf("finding %s on %s: %s (triage run %s needs a human", signal, subject, metaString(run.Meta, triggerPack, learnDetailKey), run.ID)
	if cause := knowledge.RunCause(ctx, c.store, run.ID, f, failedReason); cause != "" {
		s += ": " + cause
	}
	t := run
	if st, err := c.store.Get(ctx, subject); err == nil {
		t = st
	}
	c.record(ctx, domain.LearningFailure, t, s+")", "")
}
