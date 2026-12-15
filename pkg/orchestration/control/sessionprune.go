package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// pruneSessions removes the runtime files, sockets, scratch and worktree
// of closed sessions whose host is dead and which closed more than
// sessions.prune_after ago (#1324). It runs after scanSessions.
func (c *Controller) pruneSessions(ctx context.Context, cfg *config.Config) {
	after := cfg.Sessions.PruneAfterDuration()
	if after <= 0 {
		return
	}
	cutoff := c.now().Add(-after)
	c.sessionScanner().Prune(ctx, cutoff, func(t domain.Ticket) {
		c.removeWorktree(cfg, t, "session prune")
	})
}
