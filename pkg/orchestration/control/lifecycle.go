package control

import (
	"context"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// reapOrphans stops hosts whose session is not open: leftovers from a crash
// between spawn and record, or from a session closed while the controller
// was down.
func (c *Controller) reapOrphans(ctx context.Context, open []domain.Ticket) {
	for _, id := range c.sessionScanner().Orphans(ctx, open) {
		c.log.WarnContext(ctx, "stopping orphaned host", "session", id)
		c.stopHost(c.root.SessionDir(id))
	}
}

// stopAll is the full shutdown: end every session, then stop.
func (c *Controller) stopAll() {
	c.super.drain.Store(true)
	ctx := context.WithoutCancel(c.ctx)
	cfg := c.config()
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		c.log.Error("shutdown: list sessions", "err", err)
	}
	var wg sync.WaitGroup
	for _, t := range open {
		wg.Go(func() {
			c.stopRunner(t.ID)
			if t2, err := store.Close(ctx, c.store, "controller", t.ID, nil, "shutdown"); err != nil {
				c.log.Error("shutdown: close session", "session", t.ID, "err", err)
			} else {
				c.countClose(ctx, t2)
			}
			c.endSession(ctx, cfg, t.ID, "controller shutdown")
		})
	}
	wg.Wait()
	c.log.Info("all sessions stopped", "count", len(open))
	c.cancel()
}
