package conversation

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// NewOperator reports whether a human sender should replace the recorded
// answerer on this chat. Controller prompts never change attribution.
func NewOperator(sess domain.Ticket, actor string) bool {
	f, err := domain.DecodeFields[domain.SessionFields](sess)
	return err == nil && strings.HasPrefix(f.Key, AttentionPrefix) && f.Operator != actor && actor != "" && actor != "admin" && actor != "controller"
}

// FollowUp is a chat waiting for a worker's reaction to an answer.
type FollowUp struct {
	Chat   domain.Ticket
	Follow domain.QuestionFollow
}

// ReadyFollows selects chats that followed the delivered message. A sweep
// passes nil to find reactions whose delivery turn will never finish.
func ReadyFollows(ctx context.Context, s ChatSource, delivered *domain.Ticket) ([]FollowUp, error) {
	if delivered != nil && !strings.HasPrefix(delivered.Title, question.AnswerTitlePrefix) {
		return nil, nil
	}
	open, err := s.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return nil, err
	}
	var ready []FollowUp
	for _, chat := range open {
		f, err := domain.DecodeFields[domain.SessionFields](chat)
		if err != nil || f.Follow == nil {
			continue
		}
		fl := *f.Follow
		if delivered != nil {
			if fl.Message != delivered.ID {
				continue
			}
		} else if fl.Message != "" && fl.Asker != "" {
			if asker, err := s.Get(ctx, fl.Asker); err == nil && asker.Status != domain.StatusClosed {
				continue
			}
		}
		ready = append(ready, FollowUp{Chat: chat, Follow: fl})
	}
	return ready, nil
}

// QuestionChatOpen keeps a chat while a follow-up or threaded question is
// unsettled, or a Desk client watches it.
func QuestionChatOpen(ctx context.Context, s ChatSource, f domain.SessionFields, watched bool) bool {
	if f.Follow != nil || watched {
		return true
	}
	qs, err := s.List(ctx, store.Filter{Kind: domain.KindMessage, Status: domain.StatusOpen, MetaPack: domain.MetaDesk, MetaKey: attention.MetaChat, MetaValue: f.Key, Limit: 1})
	return err == nil && len(qs) > 0
}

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
