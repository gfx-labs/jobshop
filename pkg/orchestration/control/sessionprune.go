package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
)

// pruneSessions removes the runtime files, sockets, scratch and worktree
// of closed sessions whose host is dead and which closed more than
// sessions.prune_after ago (#1324). It works from sessDead, the ids the
// scan found closed with a dead host, so a dir with an open ticket, no
// ticket or a live host is never a candidate. Off when the setting is
// empty. It runs after scanSessions, which fills sessDead.
func (c *Controller) pruneSessions(ctx context.Context, cfg *config.Config) {
	after := cfg.Sessions.PruneAfterDuration()
	if after <= 0 {
		return
	}
	cutoff := c.now().Add(-after)
	pruner := sessionrun.Pruner{
		Dir: c.root.SessionDir, Get: c.store.Get, HostAlive: c.hostAliveFn(), Log: c.log,
		MarkPruned: c.markPruned, ForgetDead: c.forgetDead,
		RemoveWorktree: func(t domain.Ticket) { c.removeWorktree(cfg, t, "session prune") },
	}
	pruner.Prune(ctx, c.pruneCandidates(), cutoff)
}

// pruneCandidates lists the dead-closed ids not yet pruned.
func (c *Controller) pruneCandidates() []string {
	c.deadMu.Lock()
	defer c.deadMu.Unlock()
	var ids []string
	for id := range c.sessDead {
		if !c.sessPruned[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *Controller) markPruned(id string) {
	c.deadMu.Lock()
	defer c.deadMu.Unlock()
	if c.sessPruned == nil {
		c.sessPruned = map[string]bool{}
	}
	c.sessPruned[id] = true
}
