package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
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
	if !conversation.NewOperator(sess, actor) {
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
	for i := range msgs {
		if err := c.reportReactions(ctx, &msgs[i]); err != nil {
			return
		}
	}
}

// reportReactions ends the matching follow-ups on open chats.
func (c *Controller) reportReactions(ctx context.Context, delivered *domain.Ticket) error {
	ready, err := conversation.ReadyFollows(ctx, c.store, delivered)
	if err != nil {
		return err
	}
	for _, r := range ready {
		c.reportReaction(ctx, r.Chat, r.Follow)
	}
	return nil
}

// sweepQuestionFollows reports reactions whose delivery turn will never
// end here: the asker ended, or the answer had no session to go to.
func (c *Controller) sweepQuestionFollows(ctx context.Context) {
	_ = c.reportReactions(ctx, nil)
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
	return conversation.QuestionChatOpen(ctx, c.store, f, c.watched(s.ID))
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
