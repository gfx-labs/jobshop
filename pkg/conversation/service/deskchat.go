package service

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

// ChatManage holds the name lock through planning and execution. The
// writes, the chat mutex and the live session calls stay here. Archive
// and resolve close the session, resolve first closes the escalation
// ticket the chat answered for, and neither touches the journal, so the
// transcript stays for restore.
func (c *Service) ChatManage(ctx context.Context, sc rpc.Whoami, p rpc.ChatManageParams) (any, error) {
	if err := requireAdmin(sc, "chat manage"); err != nil {
		return nil, err
	}
	c.chatMu.Lock()
	defer c.chatMu.Unlock()
	plan, err := conversation.PlanChat(ctx, c.Store, c.Config(), p)
	if err != nil {
		return nil, err
	}
	t, name := plan.Session, plan.Name
	switch p.Action {
	case conversation.ActionNew:
		sess, _, err := c.keyedSession(ctx, c.Config(), sc, p.Pool, conversation.DeskPrefix+strings.ToLower(rand.Text()[:12]))
		if err != nil {
			return nil, err
		}
		if err := c.Sessions.UpdateFields(ctx, sess.ID, func(f *domain.SessionFields) { f.Named = true; f.DisplayName = name }); err != nil {
			return nil, err
		}
		if _, err := c.SessionSend(ctx, sc, rpc.SessionSendParams{ID: sess.ID, Text: p.Text, Context: p.Context, Attachments: p.Attachments}); err != nil {
			return nil, err
		}
		return c.Sessions.Info(ctx, sess.ID)
	case conversation.ActionConvert:
		// The stable routing key keeps pending messages and source references valid.
		if err := c.Sessions.UpdateFields(ctx, t.ID, func(f *domain.SessionFields) { conversation.Convert(f, name) }); err != nil {
			return nil, err
		}
	case conversation.ActionRename:
		if err := c.Sessions.SetDisplayName(ctx, sc.Actor, t.ID, name); err != nil {
			return nil, err
		}
	case conversation.ActionArchive, conversation.ActionResolve:
		if plan.ResolveID != "" {
			if _, err := c.CloseTicket(ctx, c.Config(), sc, rpc.CloseParams{ID: plan.ResolveID, Resolution: "done", Comment: conversation.ResolveComment}); err != nil && !errors.Is(err, domain.ErrClosed) {
				return nil, err
			}
		}
		if t.Status != domain.StatusClosed {
			if _, err := c.Sessions.Close(ctx, sc, rpc.SessionCloseParams{ID: t.ID, Reason: "chat archived"}); err != nil {
				return nil, err
			}
		}
		at := c.Now()
		if err := c.Sessions.UpdateFields(ctx, t.ID, func(f *domain.SessionFields) { f.Archived = &at }); err != nil {
			return nil, err
		}
	case conversation.ActionRestore:
		if plan.Reopen == nil {
			return c.Sessions.Info(ctx, t.ID)
		}
		if err := c.HumanSlot(ctx, c.Config(), t.Pool); err != nil {
			return nil, err
		}
		reopened, err := c.Store.Update(ctx, sc.Actor, t.ID, *plan.Reopen)
		if err != nil {
			return nil, err
		}
		if err := c.Sessions.Restore(reopened); err != nil {
			return nil, err
		}
	}
	return c.Sessions.Info(ctx, t.ID)
}

// DeskCommand is view-only and can target only the caller's own chat.
func (c *Service) DeskCommand(ctx context.Context, sc rpc.Whoami, p rpc.DeskCommandParams) (any, error) {
	if err := c.RequireGrant(sc, "desk-command", "desk command"); err != nil {
		return nil, err
	}
	if p.Session == "" {
		p.Session = sc.Session
	}
	if !sc.Admin && p.Session != sc.Session {
		return nil, forbidden("desk command must target this session")
	}
	t, err := c.OpenSessionTicket(ctx, p.Session)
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
	ev := rpc.Event{Kind: "desk", Op: p.Action, Session: t.ID, Args: p.Args, Time: c.Now(), Actor: sc.Actor}
	if err := c.Store.Record(ctx, sc.Actor, t.ID, "desk_command", p); err != nil {
		return nil, err
	}
	c.Stream.Publish([]rpc.Event{ev})
	return ev, nil
}
