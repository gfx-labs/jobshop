package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Attention chats (#535, moved here from Desk by #606). Every attention
// item resolves in a chat: a ticket's escalation chat when it has one
// (#379), else a chat-pool session keyed attention:<kind>:<id>. When an
// item enters attention the controller starts that chat and lets its
// first turn run, so a click attaches to a session that already
// answered. The key is kept on tickets in meta.desk.attention_chat;
// other items use the default key. A chat ends when its item leaves
// attention.
//
// The rules (keys, prompt, which chats ended, read-only limits) are in
// pkg/conversation and pkg/conversation/attention. This file starts,
// resumes, suspends and closes the sessions, and writes the meta.

const deskMetaPack = domain.MetaDesk

// AttentionChat is attention.chat: the item's chat, started when it has
// none. A pre-started chat is attached to and nothing is sent.
func (c *Service) AttentionChat(ctx context.Context, sc rpc.Whoami, p rpc.AttentionChatParams) (any, error) {
	if err := requireAdmin(sc, "attention chat"); err != nil {
		return nil, err
	}
	if p.Kind == "" || p.ID == "" || strings.ContainsAny(p.Kind+p.ID, " \n:") {
		return nil, fmt.Errorf("%w: kind and id are required", domain.ErrInvalid)
	}
	res, err := c.ensureAttentionChat(ctx, c.Config(), rpc.AttentionItem{Kind: p.Kind, ID: p.ID, Title: p.Title}, p.Why, false)
	if err != nil {
		return nil, err
	}
	if !res.Started && res.Session != "" {
		// A click on a suspended chat resumes it now, so the session is
		// back by the time the operator types.
		c.resumeSession(ctx, res.Session)
	}
	return res, nil
}

// ensureAttentionChat finds or starts the item's chat. prestart marks a
// chat the controller starts on its own: it is suspended when idle and
// closed when the item leaves attention.
func (c *Service) ensureAttentionChat(ctx context.Context, cfg *config.Config, it rpc.AttentionItem, why string, prestart bool) (rpc.AttentionChatResult, error) {
	route, err := conversation.RouteAttention(ctx, c.Store, cfg.AttentionChatPool(), it, prestart)
	if err != nil || !route.Start {
		return route.Chat, err
	}
	res, t := route.Chat, route.Ticket
	sc := rpc.Whoami{Admin: true, Actor: "controller"}
	sess, started, err := c.keyedSession(ctx, cfg, sc, res.Pool, res.Key)
	if err != nil {
		return res, err
	}
	res.Session = sess.ID
	if !started {
		return res, nil
	}
	res.Started = true
	// Read-only until a human writes: the first turn reads the item and
	// proposes, it does not act (#606).
	c.Sessions.SetReadOnly(sess.ID, true)
	if err := c.Sessions.UpdateFields(ctx, sess.ID, func(f *domain.SessionFields) {
		f.ReadOnly, f.Prestart = true, prestart
	}); err != nil {
		c.Log.WarnContext(ctx, "attention chat fields", "session", sess.ID, "err", err)
	}
	// The prompt is context for the model: the first visible turn is its
	// own summary, as for escalation chats.
	if err := c.sendMessage(ctx, sess, "", c.attentionPrompt(ctx, it, why, t)); err != nil {
		return res, err
	}
	if t.ID != "" {
		if err := c.RecordAttentionChat(ctx, t.ID, res.Key); err != nil {
			c.Log.WarnContext(ctx, "record attention chat", "ticket", t.ID, "err", err)
		}
	}
	c.Log.InfoContext(ctx, "attention chat opened", "item", it.Kind+":"+it.ID, "session", sess.ID, "prestart", prestart)
	return res, nil
}

// RecordAttentionChat keeps key in meta.desk.attention_chat.
func (c *Service) RecordAttentionChat(ctx context.Context, id, key string) error {
	return c.updateDeskMeta(ctx, id, attention.MetaChat, key)
}

// RecordAttentionSummary keeps a read-only attention chat's reply as the
// item's row summary, meta.desk.attention_summary (#607).
func (c *Service) RecordAttentionSummary(ctx context.Context, session, said string) {
	_, f, err := c.Sessions.Load(ctx, session)
	if err != nil {
		return
	}
	id, s, ok := conversation.Summarize(f.Key, said)
	if !ok {
		return
	}
	if s.Recommend != "" {
		if err := c.updateDeskMeta(ctx, id, attention.MetaRecommend, s.Recommend); err != nil {
			c.Log.WarnContext(ctx, "record attention recommendation", "ticket", id, "err", err)
		}
	}
	if err := c.updateDeskMeta(ctx, id, attention.MetaContext, s.Context); err != nil {
		c.Log.WarnContext(ctx, "record attention context", "ticket", id, "err", err)
	}
	if err := c.updateDeskMeta(ctx, id, attention.MetaSummary, s.Row); err != nil {
		c.Log.WarnContext(ctx, "record attention summary", "ticket", id, "err", err)
	}
}

// updateDeskMeta sets meta.desk.<field>, keeping the pack's other keys.
func (c *Service) updateDeskMeta(ctx context.Context, id, field, value string) error {
	_, err := c.EditMeta(ctx, "controller", id, func(t domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		if domain.MetaString(t.Meta, deskMetaPack, field) == value {
			return false, nil
		}
		d := domain.MetaMap(m[deskMetaPack])
		if d == nil {
			d = map[string]json.RawMessage{}
		}
		d[field], _ = json.Marshal(value)
		b, err := json.Marshal(d)
		m[deskMetaPack] = b
		return true, err
	})
	return err
}

// attentionPrompt is the context of a resolving chat's first turn.
func (c *Service) attentionPrompt(ctx context.Context, it rpc.AttentionItem, why string, t domain.Ticket) string {
	p := conversation.AttentionPrompt{Item: it, Why: why, Ticket: t, Actions: c.attentionActions(ctx, it)}
	if it.Kind == rpc.AttentionRun && t.Kind == domain.KindRun {
		if run, err := c.Workflow.RunResult(ctx, t); err == nil {
			p.Run = &run
		}
	}
	return p.Text()
}

// SweepAttentionChats starts chats for items that entered attention, up
// to attention.prestart_max open at once, oldest item first, and closes
// Attention chats whose item left (#606).
func (c *Service) SweepAttentionChats(ctx context.Context, cfg *config.Config) {
	if c.Sessions.Draining() {
		return
	}
	c.sweepQuestionFollows(ctx)
	pool := cfg.AttentionChatPool()
	if pool == "" {
		return
	}
	// Only a chat that actually starts needs action choices for its prompt.
	items, err := attention.BuildRows(ctx, c.Source(cfg))
	if err != nil {
		return
	}
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return
	}
	// Answered is not settled: a question's chat follows the asker (JOB-52).
	left, prestarted := conversation.Sweep(items, open, func(s domain.Ticket, f domain.SessionFields) bool { return c.QuestionChatOpen(ctx, s, f) })
	for _, l := range left {
		c.closeAttentionChat(ctx, cfg, l.Session, l.Item)
	}
	if !cfg.PrestartOn() {
		return
	}
	limit := cfg.Attention.PrestartLimit()
	p := cfg.Pools[pool]
	hasEscalation := func(t domain.Ticket) bool {
		_, _, _, ok := c.escalationChat(ctx, cfg, t)
		return ok
	}
	for _, it := range items {
		if prestarted >= limit {
			return
		}
		if p.MaxSessions > 0 {
			// Pre-started chats take pool slots, never the human one.
			n, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
			if err != nil || c.Sessions.Counted(n) >= p.MaxSessions {
				return
			}
		}
		if !conversation.Prestartable(ctx, c.Store, it, hasEscalation) {
			continue
		}
		res, err := c.ensureAttentionChat(ctx, cfg, it, "", true)
		if err != nil {
			c.Log.WarnContext(ctx, "prestart attention chat", "item", it.Kind+":"+it.ID, "err", err)
			continue
		}
		if res.Started {
			prestarted++
		}
	}
}

// closeAttentionChat ends the chat of an item that left attention.
func (c *Service) closeAttentionChat(ctx context.Context, cfg *config.Config, s domain.Ticket, item string) {
	c.Log.InfoContext(ctx, "attention item left, closing its chat", "item", item, "session", s.ID)
	_, err := c.CloseTicket(ctx, cfg, rpc.Whoami{Admin: true, Actor: "controller"}, rpc.CloseParams{ID: s.ID, Resolution: "resolved"})
	if err != nil && !errors.Is(err, domain.ErrClosed) {
		c.Log.WarnContext(ctx, "close attention chat", "session", s.ID, "err", err)
	}
}

// CheckReadOnly refuses a write from a read-only session. Which methods
// count as reads is conversation.ReadOnlyMethods.
func (c *Service) CheckReadOnly(sc rpc.Whoami, method string) error {
	if sc.Admin || sc.Session == "" || !c.Sessions.IsReadOnly(sc.Session) || conversation.ReadOnlyMethod(method) {
		return nil
	}
	return forbidden("session %s is read-only until the operator sends a message (%s)", sc.Session, method)
}

// humanWrote lifts a session's read-only state: a human sent it a message.
func (c *Service) humanWrote(ctx context.Context, id string) {
	if !c.Sessions.IsReadOnly(id) {
		return
	}
	c.Sessions.SetReadOnly(id, false)
	if err := c.Sessions.UpdateFields(ctx, id, func(f *domain.SessionFields) { f.ReadOnly = false }); err != nil {
		c.Log.WarnContext(ctx, "clear read-only", "session", id, "err", err)
	}
}

// resumeSession wakes a suspended session so its host is back before the
// next message.
func (c *Service) resumeSession(ctx context.Context, id string) {
	if _, f, err := c.Sessions.Load(ctx, id); err != nil || !f.Suspended {
		return
	}
	if err := c.Sessions.UpdateFields(ctx, id, func(f *domain.SessionFields) { f.Suspended = false }); err != nil {
		c.Log.WarnContext(ctx, "resume session", "session", id, "err", err)
	}
	c.Sessions.Wake(id)
}
