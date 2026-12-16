package service

import (
	"context"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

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
