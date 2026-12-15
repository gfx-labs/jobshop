package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// TicketSource reads a single ticket for run and question conditions.
type TicketSource func(context.Context, string) (domain.Ticket, error)

// LoadRun reads an internal run reference. Callers check scope separately.
func (get TicketSource) LoadRun(ctx context.Context, id string) (domain.Ticket, domain.RunFields, error) {
	t, err := get(ctx, id)
	if err != nil {
		return t, domain.RunFields{}, err
	}
	f, err := domain.DecodeFields[domain.RunFields](t)
	return t, f, err
}

// Run loads run state for wait evaluation.
func (get TicketSource) Run(ctx context.Context, id string) (RunState, error) {
	t, f, err := get.LoadRun(ctx, id)
	if err != nil {
		return RunState{}, err
	}
	return RunState{Closed: t.Status == domain.StatusClosed, State: f.State}, nil
}

// Question loads question state for wait evaluation.
func (get TicketSource) Question(ctx context.Context, id string) (QuestionState, error) {
	t, err := get(ctx, id)
	if err != nil {
		return QuestionState{}, err
	}
	return QuestionState{Closed: t.Status == domain.StatusClosed, Resolution: t.Resolution}, nil
}

// ValidateWait rejects conditions that can never hold: a deploy
// wait on a controller with no build commit, a question that is not a
// question ticket or lives in another project (JOB-202). An
// already-closed question is fine, the wait clears on its first
// evaluation.
func (get TicketSource) ValidateWait(ctx context.Context, w *domain.Wait, commit string, checkProject func(domain.Ticket) error) error {
	if err := w.Validate(); err != nil {
		return err
	}
	for _, cd := range w.Conds {
		if cd.Type == domain.WaitDeploy && commit == "" {
			return fmt.Errorf("%w: deploy wait: this controller reports no build commit, so it cannot tell what is deployed", domain.ErrInvalid)
		}
		if cd.Type != domain.WaitQuestion {
			continue
		}
		q, err := get(ctx, cd.Question)
		if errors.Is(err, domain.ErrNotFound) {
			return fmt.Errorf("%w: question wait: %s is not a ticket", domain.ErrInvalid, cd.Question)
		}
		if err != nil {
			return err
		}
		if _, ok := question.Of(q); !ok {
			return fmt.Errorf("%w: question wait: %s is not a question", domain.ErrInvalid, cd.Question)
		}
		if err := checkProject(q); err != nil {
			return err
		}
	}
	return nil
}

// Waiting is every open task or step with a wait.
func Waiting(open func(domain.Kind) ([]domain.Ticket, error)) ([]domain.Ticket, error) {
	var out []domain.Ticket
	for _, k := range []domain.Kind{domain.KindTask, domain.KindStep} {
		ts, err := open(k)
		if err != nil {
			return nil, err
		}
		for _, t := range ts {
			if domain.WaitOf(t) != nil {
				out = append(out, t)
			}
		}
	}
	return out, nil
}

// ResumeHolder is the session a resumed ticket is pre-assigned to: the
// parking session, while it is open and holds no claimed ticket. A session
// claims its in-progress work before anything pre-assigned, so a busy one
// would leave the resumed ticket behind unrelated work for as long as that
// takes (JOB-120). Then holder is empty and busy names the work; the
// ticket stays in its pool, and the PR and the ticket's comments carry
// the context to whichever session claims it.
func (get TicketSource) ResumeHolder(ctx context.Context, id string, claimed func() ([]domain.Ticket, error)) (holder, busy string) {
	s, err := get(ctx, id)
	if err != nil || s.Kind != domain.KindSession || s.Status == domain.StatusClosed {
		return "", ""
	}
	held, err := claimed()
	if err != nil {
		return "", "" // unknown: the pool is never wrong, only slower
	}
	if len(held) > 0 {
		return "", held[0].ID
	}
	return id, ""
}

// WithWait returns t's fields with wait set (nil removes it), keeping
// the other fields.
func WithWait(t domain.Ticket, w *domain.Wait) (json.RawMessage, error) {
	m := map[string]json.RawMessage{}
	if len(t.Fields) > 0 {
		if err := json.Unmarshal(t.Fields, &m); err != nil {
			return nil, err
		}
	}
	if w == nil {
		delete(m, "wait")
	} else {
		b, err := json.Marshal(w)
		if err != nil {
			return nil, err
		}
		m["wait"] = b
	}
	return json.Marshal(m)
}
