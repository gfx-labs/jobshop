package control

import (
	"context"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const hookMetaPack = hooksvc.MetaPack

// claimDenyDefer is how long a ticket a claim hook refused stays out of
// the queue, so the session's next claim gets other work.
const claimDenyDefer = 10 * time.Minute

func (c *Controller) guard(ctx context.Context, sc scope, p rpc.GuardParams) (any, error) {
	if p.Action == "" {
		return nil, fmt.Errorf("%w: action is required", domain.ErrInvalid)
	}
	ev := hooks.GuardEvent{Action: p.Action, Target: p.Target, Detail: p.Detail, Session: sc.session, Pool: sc.pool, Project: sc.project, Extra: p.Extra}
	if !sc.admin {
		if t, err := c.currentTicket(ctx, sc, ""); err == nil {
			ev.Ticket = &t
		}
	}
	r, err := c.hooks().Guard(ctx, sc.actor, ev)
	if err != nil {
		return nil, err
	}
	return rpc.GuardResult(r), nil
}

func (c *Controller) askedHuman(ctx context.Context, key string) (rpc.GuardResult, bool) {
	r, ok := c.hooks().AskedHuman(ctx, key)
	return rpc.GuardResult(r), ok
}

// claimHook runs claim hooks for a session claim; any answer but allow
// refuses the claim. ask_human on claim is a deny: there is no ticket to
// wait on before the claim exists.
func (c *Controller) claimHook(ctx context.Context, sc scope, t domain.Ticket) error {
	cfg := c.config()
	if sc.admin || len(cfg.Hooks) == 0 {
		return nil
	}
	a := c.hooks().Run(ctx, cfg, hooks.GuardEvent{On: config.HookClaim, Session: sc.session, Pool: sc.pool, Project: sc.project, Ticket: &t})
	if a.Decision == domain.GuardAllow {
		return nil
	}
	return forbidden("claim hook %s: %s", a.Decision, a.Reason)
}

func (c *Controller) runDeskHandler(ctx context.Context, cfg *config.Config, name string, dc config.DeskCommand, in []byte) (rpc.DeskExecResult, int, error) {
	out, exit, err := c.hooks().RunDeskHandler(ctx, cfg, name, dc, in, maxDeskExecOutput)
	return rpc.DeskExecResult{Output: out}, exit, err
}

// pruneSync deletes old guard and desk handler journals.
func (c *Controller) pruneSync(ctx context.Context, _ *config.Config) {
	now := c.now()
	if !c.cleanup.SyncDue(now) {
		return
	}
	n, err := c.hooks().PruneJournals(ctx, now)
	c.logPrune(ctx, "sync journal prune", "sync journal pruned", "invocations", int64(n), err)
}
