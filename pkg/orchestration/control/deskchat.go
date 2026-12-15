package control

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// chatManage holds the name lock through planning and execution. The
// writes, the chat mutex and the live session calls stay here. Archive
// and resolve close the session, resolve first closes the escalation
// ticket the chat answered for, and neither touches the journal, so the
// transcript stays for restore.
func (c *Controller) chatManage(ctx context.Context, sc scope, p rpc.ChatManageParams) (any, error) {
	if err := requireAdmin(sc, "chat manage"); err != nil {
		return nil, err
	}
	c.chatMu.Lock()
	defer c.chatMu.Unlock()
	plan, err := conversation.PlanChat(ctx, c.store, c.config(), p)
	if err != nil {
		return nil, err
	}
	t, name := plan.Session, plan.Name
	switch p.Action {
	case conversation.ActionNew:
		sess, _, err := c.keyedSession(ctx, c.config(), sc, p.Pool, conversation.DeskPrefix+strings.ToLower(rand.Text()[:12]))
		if err != nil {
			return nil, err
		}
		if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) { f.Named = true; f.DisplayName = name }); err != nil {
			return nil, err
		}
		if _, err := c.sessionSend(ctx, sc, rpc.SessionSendParams{ID: sess.ID, Text: p.Text, Context: p.Context, Attachments: p.Attachments}); err != nil {
			return nil, err
		}
		return c.sessionInfo(ctx, sess.ID)
	case conversation.ActionConvert:
		// The stable routing key keeps pending messages and source references valid.
		if err := c.updateSessionFields(ctx, t.ID, func(f *domain.SessionFields) { conversation.Convert(f, name) }); err != nil {
			return nil, err
		}
	case conversation.ActionRename:
		if err := c.setDisplayName(ctx, sc.actor, t.ID, name); err != nil {
			return nil, err
		}
	case conversation.ActionArchive, conversation.ActionResolve:
		if plan.ResolveID != "" {
			if _, err := c.closeTicketIn(ctx, c.config(), sc, rpc.CloseParams{ID: plan.ResolveID, Resolution: "done", Comment: conversation.ResolveComment}); err != nil && !errors.Is(err, domain.ErrClosed) {
				return nil, err
			}
		}
		if t.Status != domain.StatusClosed {
			if _, err := c.sessionCloseRPC(ctx, sc, rpc.SessionCloseParams{ID: t.ID, Reason: "chat archived"}); err != nil {
				return nil, err
			}
		}
		at := c.now()
		if err := c.updateSessionFields(ctx, t.ID, func(f *domain.SessionFields) { f.Archived = &at }); err != nil {
			return nil, err
		}
	case conversation.ActionRestore:
		if plan.Reopen == nil {
			return c.sessionInfo(ctx, t.ID)
		}
		if err := c.humanSlot(ctx, c.config(), t.Pool); err != nil {
			return nil, err
		}
		reopened, err := c.store.Update(ctx, sc.actor, t.ID, *plan.Reopen)
		if err != nil {
			return nil, err
		}
		if err := c.openSession(reopened); err != nil {
			return nil, err
		}
		c.drive(c.config(), reopened)
	}
	return c.sessionInfo(ctx, t.ID)
}

// deskCommand is view-only and can target only the caller's own chat.
func (c *Controller) deskCommand(ctx context.Context, sc scope, p rpc.DeskCommandParams) (any, error) {
	if err := c.requireGrant(sc, "desk-command", "desk command"); err != nil {
		return nil, err
	}
	if p.Session == "" {
		p.Session = sc.session
	}
	if !sc.admin && p.Session != sc.session {
		return nil, forbidden("desk command must target this session")
	}
	t, err := c.openSessionTicket(ctx, p.Session)
	if err != nil {
		return nil, err
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return nil, fmt.Errorf("%w: desk commands require a named chat", domain.ErrInvalid)
	}
	if err := conversation.CheckViewTarget(f); err != nil {
		return nil, err
	}
	if err := conversation.CheckView(p); err != nil {
		return nil, err
	}
	ev := rpc.Event{Kind: "desk", Op: p.Action, Session: t.ID, Args: p.Args, Time: c.now(), Actor: sc.actor}
	if err := c.store.Record(ctx, sc.actor, t.ID, "desk_command", p); err != nil {
		return nil, err
	}
	c.events.Publish([]rpc.Event{ev})
	return ev, nil
}
