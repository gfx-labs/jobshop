package service

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Question chats (JOB-52) work like escalation chats: the operator talks
// to the chat agent, which answers the asking worker with question.answer
// (grant question-answer), then reports the worker's reaction in the
// chat. A re-ask from the same session on the same ticket threads into
// the open chat. The chat stays open while a follow-up or re-ask is
// unsettled or a Desk client watches it.

// GrantQuestionAnswer lets a chat relay an operator's answer in its project.
const GrantQuestionAnswer = "question-answer"

// noteOperator keeps the human who wrote to an attention chat, so the
// answer the chat relays records them as from.
func (c *Service) noteOperator(ctx context.Context, sess domain.Ticket, actor string) {
	if !conversation.NewOperator(sess, actor) {
		return
	}
	if err := c.Sessions.UpdateFields(ctx, sess.ID, func(f *domain.SessionFields) { f.Operator = actor }); err != nil {
		c.Log.WarnContext(ctx, "record chat operator", "session", sess.ID, "err", err)
	}
}

// chatAnswerFrom is who a session's answer is from: the operator who
// wrote to the chat, else the session.
func (c *Service) chatAnswerFrom(ctx context.Context, sc rpc.Whoami) string {
	if _, f, err := c.Sessions.Load(ctx, sc.Session); err == nil && f.Operator != "" {
		return f.Operator
	}
	return sc.Actor
}

// followAnswer marks the answering chat as waiting on the asker's
// reaction to message (nil when the asker had ended).
func (c *Service) followAnswer(ctx context.Context, chat string, qt domain.Ticket, qm questionMeta, msg *domain.Ticket) {
	if chat == "" {
		return
	}
	fl := &domain.QuestionFollow{Question: qt.ID, Ticket: qm.Ticket, Asker: qm.Session, Since: c.Now().UTC()}
	if msg != nil {
		fl.Message = msg.ID
	}
	if err := c.Sessions.UpdateFields(ctx, chat, func(f *domain.SessionFields) { f.Follow = fl }); err != nil {
		c.Log.WarnContext(ctx, "follow answer", "session", chat, "err", err)
	}
}

// AnswerDelivered is called after the turn that delivered msgs ended: a
// chat following one of them reports the reaction now.
func (c *Service) AnswerDelivered(ctx context.Context, msgs []domain.Ticket) {
	for i := range msgs {
		if err := c.reportReactions(ctx, &msgs[i]); err != nil {
			return
		}
	}
}

// reportReactions ends the matching follow-ups on open chats.
func (c *Service) reportReactions(ctx context.Context, delivered *domain.Ticket) error {
	ready, err := conversation.ReadyFollows(ctx, c.Store, delivered)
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
func (c *Service) sweepQuestionFollows(ctx context.Context) {
	_ = c.reportReactions(ctx, nil)
}

// reportReaction tells the chat what the asker did after the answer and
// ends the follow-up.
func (c *Service) reportReaction(ctx context.Context, chat domain.Ticket, fl domain.QuestionFollow) {
	if err := c.Sessions.UpdateFields(ctx, chat.ID, func(f *domain.SessionFields) { f.Follow = nil }); err != nil {
		c.Log.WarnContext(ctx, "end follow-up", "session", chat.ID, "err", err)
		return
	}
	text := conversation.QuestionReaction(ctx, c.Store, fl, c.Now, func(t domain.Ticket) (string, string) {
		rm, ok := reportOf(t)
		if !ok {
			return "", ""
		}
		return rm.State, rm.Note
	})
	if err := c.sendMessage(ctx, chat, "", text); err != nil {
		c.Log.WarnContext(ctx, "report reaction", "session", chat.ID, "err", err)
	}
	c.Log.InfoContext(ctx, "question reaction", "question", fl.Question, "session", chat.ID)
}

// A re-ask is linked before it is announced. An active follow-up announces it later.
func (c *Service) threadQuestion(ctx context.Context, q domain.Ticket, qm questionMeta) {
	chat, key, prompt := conversation.QuestionThread(ctx, c.Store, q, qm)
	if key == "" {
		return
	}
	if err := c.RecordAttentionChat(ctx, q.ID, key); err != nil {
		c.Log.WarnContext(ctx, "thread question", "question", q.ID, "err", err)
		return
	}
	if prompt != "" {
		if err := c.sendMessage(ctx, chat, "", prompt); err != nil {
			c.Log.WarnContext(ctx, "thread question", "session", chat.ID, "err", err)
		}
	}
}

// QuestionChatOpen keeps a chat open for follow-ups, threaded questions or Desk watchers.
func (c *Service) QuestionChatOpen(ctx context.Context, s domain.Ticket, f domain.SessionFields) bool {
	return conversation.QuestionChatOpen(ctx, c.Store, f, c.Sessions.Watched(s.ID))
}
