package conversation

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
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
	if err := p.Origin.Validate(); err != nil {
		return false, err
	}
	probe = p.Attach && p.Text == "" && p.Context == "" && len(p.Attachments) == 0
	hasBinding := p.Gateway != "" || p.Channel != ""
	switch {
	case !probe && strings.TrimSpace(p.Text) == "" && strings.TrimSpace(p.Context) == "" && len(p.Attachments) == 0:
		return false, fmt.Errorf("%w: text is required", domain.ErrInvalid)
	case p.ID != "" && (p.Pool != "" || p.Key != "" || hasBinding):
		return false, fmt.Errorf("%w: give id, binding (gateway+channel), or pool and key", domain.ErrInvalid)
	case hasBinding && (p.Pool != "" || p.Key != ""):
		return false, fmt.Errorf("%w: give binding (gateway+channel) or pool and key, not both", domain.ErrInvalid)
	case p.ID != "":
		return probe, nil
	case p.Attach:
		return false, fmt.Errorf("%w: rw attach needs a session id", domain.ErrInvalid)
	case hasBinding:
		if p.Gateway == "" || p.Channel == "" {
			return false, fmt.Errorf("%w: both gateway and channel are required", domain.ErrInvalid)
		}
		return false, nil
	case p.Pool == "" || p.Key == "":
		return false, fmt.Errorf("%w: give a session id, gateway and channel, or pool and key", domain.ErrInvalid)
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

// Message drafts a session inbox ticket. The first line is its title and
// context is separate from the operator-visible text.
func Message(sess domain.Ticket, id, text string, f domain.MessageFields) (store.NewTicket, error) {
	f.To, f.Context = sess.ID, strings.TrimSpace(f.Context)
	fields, err := json.Marshal(f)
	if err != nil {
		return store.NewTicket{}, err
	}
	title, body, _ := strings.Cut(text, "\n")
	return store.NewTicket{
		ID: id, Project: sess.Project, Kind: domain.KindMessage, Title: title, Body: body, Fields: fields,
	}, nil
}

// RouteKeyed finds the existing session across pools. Only a chat pool
// can start a new session for a missing key.
func RouteKeyed(ctx context.Context, s ChatSource, cfg *config.Config, pool, key string) (session domain.Ticket, start bool, err error) {
	if t, ok, err := OpenKeyed(ctx, s, key); err != nil || ok {
		if ok && t.Pool != pool {
			return t, false, fmt.Errorf("%w: key %q belongs to session %s in pool %q", domain.ErrConflict, key, t.ID, t.Pool)
		}
		return t, false, err
	}
	p, ok := cfg.Pools[pool]
	if !ok {
		return domain.Ticket{}, false, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, pool)
	}
	if !p.Chat() {
		return domain.Ticket{}, false, fmt.Errorf("%w: pool %s is not a chat pool; send to a session id", domain.ErrInvalid, pool)
	}
	return domain.Ticket{}, true, nil
}

// Prestartable reports whether the item gets a pre-started chat. Escalation tickets
// get the escalation chat from the escalation sweep instead.
func Prestartable(ctx context.Context, s ChatSource, it rpc.AttentionItem, hasEscalation func(domain.Ticket) bool) bool {
	if !slices.Contains(attention.TicketKinds, it.Kind) {
		return true
	}
	t, err := s.Get(ctx, it.ID)
	if err != nil {
		return false
	}
	if it.Kind == rpc.AttentionQuestion {
		return true
	}
	if _, ok := EscalationOf(t); ok {
		return false
	}
	return !Hold(t) || !hasEscalation(t)
}
