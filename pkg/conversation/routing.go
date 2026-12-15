package conversation

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ChatSource gives routing and follow-up policy read-only access to tickets.
type ChatSource interface {
	Get(context.Context, string) (domain.Ticket, error)
	List(context.Context, store.Filter) ([]domain.Ticket, error)
}

// CheckSend validates the message and its destination. Only an exactly
// empty attach is a probe, not one containing whitespace.
func CheckSend(p rpc.SessionSendParams) (probe bool, err error) {
	if err := ValidateAttachments(p.Attachments); err != nil {
		return false, err
	}
	probe = p.Attach && p.Text == "" && p.Context == "" && len(p.Attachments) == 0
	switch {
	case !probe && strings.TrimSpace(p.Text) == "" && strings.TrimSpace(p.Context) == "" && len(p.Attachments) == 0:
		return false, fmt.Errorf("%w: text is required", domain.ErrInvalid)
	case p.ID != "" && (p.Pool != "" || p.Key != ""):
		return false, fmt.Errorf("%w: give id or pool and key, not both", domain.ErrInvalid)
	case p.ID != "":
		return probe, nil
	case p.Attach:
		return false, fmt.Errorf("%w: rw attach needs a session id", domain.ErrInvalid)
	case p.Pool == "" || p.Key == "":
		return false, fmt.Errorf("%w: give a session id, or pool and key", domain.ErrInvalid)
	}
	return false, nil
}

// OpenKeyed looks across pools so callers can distinguish a missing key
// from a key in another pool.
func OpenKeyed(ctx context.Context, s ChatSource, key string) (domain.Ticket, bool, error) {
	open, err := s.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Key: key})
	if err != nil {
		return domain.Ticket{}, false, err
	}
	for _, t := range open {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil && f.Key == key {
			return t, true, nil
		}
	}
	return domain.Ticket{}, false, nil
}

// AttentionRoute identifies an existing chat or the chat to start. Ticket
// is the source for the prompt and the link back to the chat, if any.
type AttentionRoute struct {
	Chat   rpc.AttentionChatResult
	Ticket domain.Ticket
	Start  bool
}

// RouteAttention prefers the escalation chat except for questions, which
// keep their own answer thread. A prestart never revives an archived chat.
func RouteAttention(ctx context.Context, s ChatSource, pool string, it rpc.AttentionItem, prestart bool) (AttentionRoute, error) {
	r := AttentionRoute{Chat: rpc.AttentionChatResult{Kind: it.Kind, ID: it.ID, Key: attention.Key(it.Kind, it.ID), Pool: pool}}
	if slices.Contains(attention.TicketKinds, it.Kind) {
		t, err := s.Get(ctx, it.ID)
		if err != nil {
			return r, err
		}
		r.Ticket = t
		if e, ok := EscalationOf(t); ok && it.Kind != rpc.AttentionQuestion {
			r.Chat.Key, r.Chat.Session, r.Chat.Pool = e.Key, e.Session, e.Pool
			if e.Session == "" {
				return r, fmt.Errorf("%w: escalation chat for %s is still starting", domain.ErrConflict, t.ID)
			}
			return r, nil
		}
		if k := domain.MetaString(t.Meta, domain.MetaDesk, attention.MetaChat); k != "" {
			r.Chat.Key = k
		}
	}
	if pool == "" {
		return r, fmt.Errorf("%w: no chat pool for attention chats (attention.prestart_pool, or an operator chat pool)", domain.ErrInvalid)
	}
	sess, ok, err := OpenKeyed(ctx, s, r.Chat.Key)
	if err != nil {
		return r, err
	}
	if ok {
		r.Chat.Session, r.Chat.Pool = sess.ID, sess.Pool
		return r, nil
	}
	if prestart {
		closed, err := s.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusClosed, Key: r.Chat.Key, Order: store.OrderNewest, Limit: 1})
		if err != nil {
			return r, err
		}
		if len(closed) > 0 {
			f, _ := domain.DecodeFields[domain.SessionFields](closed[0])
			if f.Archived != nil {
				return r, nil
			}
		}
	}
	r.Start = true
	return r, nil
}
