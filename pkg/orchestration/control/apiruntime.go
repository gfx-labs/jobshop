package control

import (
	"context"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// clk is the controller's clock; the wall clock for a Controller built
// without Run (internal tests).
func (c *Controller) clk() clock.Clock {
	if c.opt.Clock != nil {
		return c.opt.Clock
	}
	return clock.Real{}
}

func (c *Controller) now() time.Time { return c.clk().Now() }

// after is time.After on the controller's clock.
func (c *Controller) after(d time.Duration) <-chan time.Time { return c.clk().After(d) }

// endSession stops a session's socket, frees everything it held and removes
// its worktree.
func (c *Controller) endSession(ctx context.Context, cfg *config.Config, id, reason string) {
	c.sessions().EndSession(ctx, cfg, id, reason)
}

// sessionInfoOf is sessionInfo given the session's ticket (nil if it has
// none) and the in-progress tickets it holds.
func (c *Controller) sessionInfoOf(id string, sess *domain.Ticket, held []domain.Ticket) rpc.SessionInfo {
	dir := c.root.SessionDir(id)
	info := rpc.LiveSessionInfo(id, sess, held)
	info.Alive, info.HostPid = session.HostAlive(dir), session.HostPid(dir)
	c.super.FillInfo(id, &info)
	if info.ToolTarget != "" || info.ToolIntent != "" {
		// A command line can carry a secret: redact as the journal is.
		red := c.redactor(sessionEnv(dir))
		info.ToolTarget, info.ToolIntent = red.Text(info.ToolTarget), red.Text(info.ToolIntent)
	}
	if !info.Alive {
		info.AgentPid = 0
		if ex, ok := host.ReadExit(dir); ok {
			info.Exit = ex.Reason
		}
	}
	if seq, at := host.JournalTail(dir); seq > 0 {
		info.Seq, info.SeqTime = seq, &at
	}
	return info
}

// sessionBusy reports whether the controller runs a turn on the session now.
func (c *Controller) sessionBusy(id string) bool {
	return c.super.Busy(id)
}
