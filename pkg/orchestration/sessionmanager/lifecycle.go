package sessionmanager

import (
	"context"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// ReapOrphans stops hosts whose session is not open: leftovers from a crash
// between spawn and record, or from a session closed while the controller
// was down.
func (c *Manager) ReapOrphans(ctx context.Context, open []domain.Ticket) {
	for _, id := range c.SessionScanner().Orphans(ctx, open) {
		c.Log.WarnContext(ctx, "stopping orphaned host", "session", id)
		c.StopHost(c.Root.SessionDir(id))
	}
}

// StopAll is the full shutdown: end every session, then stop.
func (c *Manager) StopAll() {
	ctx := context.WithoutCancel(c.Context)
	cfg := c.Config()
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		c.Log.Error("shutdown: list sessions", "err", err)
	}
	var wg sync.WaitGroup
	for _, t := range open {
		wg.Go(func() {
			c.StopRunner(t.ID)
			if t2, err := c.Store.Close(ctx, "controller", t.ID, nil, "shutdown"); err != nil {
				c.Log.Error("shutdown: close session", "session", t.ID, "err", err)
			} else {
				c.CountClose(ctx, t2)
			}
			c.EndSession(ctx, cfg, t.ID, "controller shutdown")
		})
	}
	wg.Wait()
	c.Log.Info("all sessions stopped", "count", len(open))
}

// EndSession stops a session's socket, frees everything it held and removes
// its worktree.
func (c *Manager) EndSession(ctx context.Context, cfg *config.Config, id, reason string) {
	c.CloseSession(id)
	c.Super.SetReadOnly(id, false)
	// Every caller stopped the host first, so exit.json is written.
	c.saveEnded(ctx, id)
	if t, err := c.Store.Get(ctx, id); err == nil {
		c.RemoveWorktree(cfg, t, "endSession: "+reason)
		c.RemoveSlotHome(cfg, t)
	}
	released, err := c.Store.Expire(ctx, "controller", id, reason)
	if err != nil {
		c.Log.ErrorContext(ctx, "release session claims", "session", id, "err", err)
		return
	}
	c.StepEvents(ctx, cfg, released)
	if len(released) > 0 {
		c.Log.InfoContext(ctx, "released session claims", "session", id, "tickets", released)
	}
}
