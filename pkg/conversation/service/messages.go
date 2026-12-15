package service

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

const resolutionDelivered = "delivered"

// CheckInterrupt refuses an interrupt message to a pool whose interrupt
// setting is refuse (JOB-206). to is a MessageFields.To: pool:<name>, a
// session id or a session key. A recipient that resolves to no session is
// not refused here: the message waits like any other.
func (c *Service) CheckInterrupt(ctx context.Context, to string) error {
	pool, ok := strings.CutPrefix(to, "pool:")
	if !ok {
		pool = c.recipientPool(ctx, to)
	}
	if p, ok := c.Config().Pools[pool]; ok && p.RefusesInterrupt() {
		return forbidden("pool %s does not accept interrupt messages (interrupt: %s); send without interrupt", pool, config.InterruptRefuse)
	}
	return nil
}

// recipientPool is the pool of the open session to names by id or key, or
// "" when none does.
func (c *Service) recipientPool(ctx context.Context, to string) string {
	if t, err := c.Store.Get(ctx, to); err == nil {
		if t.Kind == domain.KindSession {
			return t.Pool
		}
		return ""
	}
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return ""
	}
	for _, t := range open {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil && f.Key == to {
			return t.Pool
		}
	}
	return ""
}

// Inbox returns open messages addressed to this session by id or key, or
// to its pool. interruptOnly limits it to interrupt messages.
func (c *Service) Inbox(ctx context.Context, id, pool string, interruptOnly bool) []domain.Ticket {
	msgs, err := c.Store.List(ctx, store.Filter{Kind: domain.KindMessage, Status: domain.StatusOpen})
	if err != nil {
		return nil
	}
	var key string
	if t, err := c.Store.Get(ctx, id); err == nil {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
			key = f.Key
		}
	}
	return conversation.Addressed(msgs, conversation.Recipients(id, pool, key), interruptOnly)
}

// ClaimMessages takes a batch for one prompt. Each message is
// claimed (the first session to claim a pool message wins) and closed as
// delivered before the prompt, so the agent never sees a message as its
// current ticket. Delivery is at most once: a crash mid-prompt loses it.
func (c *Service) ClaimMessages(ctx context.Context, id, pool string, log *slog.Logger) []domain.Ticket {
	var claimed []domain.Ticket
	attachmentBytes := 0
	for _, m := range c.Inbox(ctx, id, pool, false) {
		f, _ := domain.DecodeFields[domain.MessageFields](m)
		size := 0
		for _, a := range f.Attachments {
			size += a.Size
		}
		if !conversation.FitsBudget(len(claimed), attachmentBytes, size) {
			break
		}
		t, cl, err := c.Store.Claim(ctx, m.ID, id, c.LeaseDur())
		if err != nil {
			continue // another session took it
		}
		if _, err := store.Close(ctx, c.Store, "controller", t.ID, &cl, resolutionDelivered); err != nil && !errors.Is(err, domain.ErrClosed) {
			log.WarnContext(ctx, "close delivered message", "message", t.ID, "err", err)
			continue
		}
		claimed = append(claimed, t)
		attachmentBytes += size
	}
	return claimed
}
