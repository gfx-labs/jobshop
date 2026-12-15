package sessionmanager

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// PruneSessions removes the runtime files, sockets, scratch and worktree
// of closed sessions whose host is dead and which closed more than
// sessions.prune_after ago (#1324). It runs after ScanSessions.
func (c *Manager) PruneSessions(ctx context.Context, cfg *config.Config) {
	after := cfg.Sessions.PruneAfterDuration()
	if after <= 0 {
		return
	}
	cutoff := c.Clock.Now().Add(-after)
	c.SessionScanner().Prune(ctx, cutoff, func(t domain.Ticket) {
		c.RemoveWorktree(cfg, t, "session prune")
	})
}
