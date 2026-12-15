package control

import (
	"context"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Question chats (JOB-52) work like escalation chats: the operator talks
// to the chat agent, which answers the asking worker with question.answer
// (grant question-answer), then reports the worker's reaction in the
// chat. A re-ask from the same session on the same ticket threads into
// the open chat. The chat stays open while a follow-up or re-ask is
// unsettled or a Desk client watches it.

const grantQuestionAnswer = "question-answer"

// noteOperator keeps the human who wrote to an attention chat, so the
// answer the chat relays records them as from.
func (c *Controller) noteOperator(ctx context.Context, sess domain.Ticket, actor string) {
	f, err := domain.DecodeFields[domain.SessionFields](sess)
	if err != nil || !strings.HasPrefix(f.Key, conversation.AttentionPrefix) || f.Operator == actor || actor == "" || actor == "admin" || actor == "controller" {
		return
	}
	if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) { f.Operator = actor }); err != nil {
		c.log.WarnContext(ctx, "record chat operator", "session", sess.ID, "err", err)
	}
}

// chatAnswerFrom is who a session's answer is from: the operator who
// wrote to the chat, else the session.
func (c *Controller) chatAnswerFrom(ctx context.Context, sc scope) string {
	if _, f, err := c.loadSession(ctx, sc.session); err == nil && f.Operator != "" {
		return f.Operator
	}
	return sc.actor
}

// followAnswer marks the answering chat as waiting on the asker's
// reaction to message (nil when the asker had ended).
func (c *Controller) followAnswer(ctx context.Context, chat string, qt domain.Ticket, qm questionMeta, msg *domain.Ticket) {
	if chat == "" {
		return
	}
	fl := &domain.QuestionFollow{Question: qt.ID, Ticket: qm.Ticket, Asker: qm.Session, Since: c.now().UTC()}
	if msg != nil {
		fl.Message = msg.ID
	}
	if err := c.updateSessionFields(ctx, chat, func(f *domain.SessionFields) { f.Follow = fl }); err != nil {
		c.log.WarnContext(ctx, "follow answer", "session", chat, "err", err)
	}
}

// answerDelivered is called after the turn that delivered msgs ended: a
// chat following one of them reports the reaction now.
func (c *Controller) answerDelivered(ctx context.Context, msgs []domain.Ticket) {
	for _, m := range msgs {
		if !strings.HasPrefix(m.Title, answerTitlePrefix) {
			continue
		}
		if err := c.reportReactions(ctx, func(fl domain.QuestionFollow) bool { return fl.Message == m.ID }); err != nil {
			return
		}
	}
}

// reportReactions ends the matching follow-ups on open chats.
func (c *Controller) reportReactions(ctx context.Context, ready func(domain.QuestionFollow) bool) error {
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return err
	}
	for _, s := range open {
		f, err := domain.DecodeFields[domain.SessionFields](s)
		if err == nil && f.Follow != nil && ready(*f.Follow) {
			c.reportReaction(ctx, s, *f.Follow)
		}
	}
	return nil
}

// sweepQuestionFollows reports reactions whose delivery turn will never
// end here: the asker ended, or the answer had no session to go to.
func (c *Controller) sweepQuestionFollows(ctx context.Context) {
	_ = c.reportReactions(ctx, func(fl domain.QuestionFollow) bool {
		if fl.Message == "" || fl.Asker == "" {
			return true
		}
		a, err := c.store.Get(ctx, fl.Asker)
		return err != nil || a.Status == domain.StatusClosed
	})
}

// reportReaction tells the chat what the asker did after the answer and
// ends the follow-up.
func (c *Controller) reportReaction(ctx context.Context, chat domain.Ticket, fl domain.QuestionFollow) {
	if err := c.updateSessionFields(ctx, chat.ID, func(f *domain.SessionFields) { f.Follow = nil }); err != nil {
		c.log.WarnContext(ctx, "end follow-up", "session", chat.ID, "err", err)
		return
	}
	text := conversation.QuestionReaction(ctx, c.store, fl, c.now, func(t domain.Ticket) (string, string) {
		rm, ok := reportOf(t)
		if !ok {
			return "", ""
		}
		return rm.State, rm.Note
	})
	if err := c.sendMessage(ctx, chat, "", text); err != nil {
		c.log.WarnContext(ctx, "report reaction", "session", chat.ID, "err", err)
	}
	c.log.InfoContext(ctx, "question reaction", "question", fl.Question, "session", chat.ID)
}

// A re-ask is linked before it is announced. An active follow-up announces it later.
func (c *Controller) threadQuestion(ctx context.Context, q domain.Ticket, qm questionMeta) {
	chat, key, prompt := conversation.QuestionThread(ctx, c.store, q, qm)
	if key == "" {
		return
	}
	if err := c.recordAttentionChat(ctx, q.ID, key); err != nil {
		c.log.WarnContext(ctx, "thread question", "question", q.ID, "err", err)
		return
	}
	if prompt != "" {
		if err := c.sendMessage(ctx, chat, "", prompt); err != nil {
			c.log.WarnContext(ctx, "thread question", "session", chat.ID, "err", err)
		}
	}
}

// questionChatOpen: a question chat stays open while its follow-up or a
// threaded question is unsettled, or while a Desk client watches it.
func (c *Controller) questionChatOpen(ctx context.Context, s domain.Ticket, f domain.SessionFields) bool {
	if f.Follow != nil || c.watched(s.ID) {
		return true
	}
	qs, err := c.store.List(ctx, store.Filter{Kind: domain.KindMessage, Status: domain.StatusOpen, MetaPack: deskMetaPack, MetaKey: attention.MetaChat, MetaValue: f.Key, Limit: 1})
	return err == nil && len(qs) > 0
}

// watch counts a Desk client streaming session id; the returned func
// ends it.
func (c *Controller) watch(id string) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.watchers == nil {
		c.watchers = map[string]int{}
	}
	c.watchers[id]++
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.watchers[id]--; c.watchers[id] <= 0 {
			delete(c.watchers, id)
		}
	}
}

func (c *Controller) watched(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watchers[id] > 0
}
