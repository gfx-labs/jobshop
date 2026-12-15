package conversation

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func answerHere(id string) string {
	return "\nShow it to the operator and answer it here with `jobshop answer " + id + " \"<text>\"` when they reply."
}

// QuestionThread finds the earlier chat for the same asker and work ticket.
// An active follow-up will announce the re-ask itself, so its prompt is empty.
func QuestionThread(ctx context.Context, s ChatSource, q domain.Ticket, qm question.Meta) (chat domain.Ticket, key, prompt string) {
	if qm.Session == "" {
		return domain.Ticket{}, "", ""
	}
	open, err := s.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return domain.Ticket{}, "", ""
	}
	for _, session := range open {
		f, err := domain.DecodeFields[domain.SessionFields](session)
		id, ok := strings.CutPrefix(f.Key, QuestionChatPrefix)
		if err != nil || !ok {
			continue
		}
		first, err := s.Get(ctx, id)
		if err != nil {
			continue
		}
		if fm, ok := question.Of(first); !ok || fm.Session != qm.Session || fm.Ticket != qm.Ticket {
			continue
		}
		if f.Follow == nil {
			prompt = fmt.Sprintf("The asking session %s asked again on %s. New question %s:\n%s", qm.Session, qm.Ticket, q.ID, q.Body) + answerHere(q.ID)
		}
		return session, f.Key, prompt
	}
	return domain.Ticket{}, "", ""
}

func reask(ctx context.Context, s ChatSource, fl domain.QuestionFollow) (domain.Ticket, bool) {
	if fl.Asker == "" {
		return domain.Ticket{}, false
	}
	qs, err := s.List(ctx, store.Filter{Kind: domain.KindMessage, Status: domain.StatusOpen, MetaPack: domain.MetaQuestion, MetaKey: "session", MetaValue: fl.Asker, Order: store.OrderNewest})
	if err != nil {
		return domain.Ticket{}, false
	}
	for _, q := range qs {
		if qm, ok := question.Of(q); ok && q.ID != fl.Question && qm.Ticket == fl.Ticket {
			return q, true
		}
	}
	return domain.Ticket{}, false
}

// QuestionReaction explains what happened after the answer. An open re-ask
// takes precedence over the state of the original work ticket.
func QuestionReaction(ctx context.Context, s ChatSource, fl domain.QuestionFollow, now func() time.Time, report func(domain.Ticket) (string, string)) string {
	head := fmt.Sprintf("Reaction of the asking session %s on %s to the answer to %s: ", fl.Asker, fl.Ticket, fl.Question)
	if q, ok := reask(ctx, s, fl); ok {
		return head + "re-asked. New question " + q.ID + ": " + strings.TrimPrefix(q.Title, "Question: ") + answerHere(q.ID)
	}
	t, err := s.Get(ctx, fl.Ticket)
	if err != nil {
		return head + "unknown (" + err.Error() + ")."
	}
	if t.Status == domain.StatusClosed {
		return head + "resolved: " + t.ID + " is closed (" + t.Resolution + "). Tell the operator, then this chat can end."
	}
	if w := domain.WaitOf(t); w != nil {
		return head + "parked: " + t.ID + " waits on " + w.Reason + ". Tell the operator."
	}
	if t.DeferUntil.After(now()) {
		return head + "parked: " + t.ID + " is deferred until " + t.DeferUntil.UTC().Format("2006-01-02 15:04 MST") + ". Tell the operator."
	}
	if state, note := report(t); state != "" && state != rpc.ReportProgress {
		if note != "" {
			note = " (" + note + ")"
		}
		return head + "resolved: " + t.ID + " reported " + state + note + ". Tell the operator."
	}
	return head + "resolved: " + t.ID + " is " + string(t.Status) + ". Tell the operator."
}
