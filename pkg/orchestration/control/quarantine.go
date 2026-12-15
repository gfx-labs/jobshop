package control

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

const (
	poolCrashes  = scaleplan.PoolCrashLimit
	poolPause    = scaleplan.PoolPause
	poolMetaPack = scaleplan.PoolMetaPack
)

// crashRelease checks each released ticket for repeated session crashes.
func (c *Controller) crashRelease(ctx context.Context, sessionID string) {
	held, err := c.store.List(ctx, store.Filter{Holder: sessionID, Status: domain.StatusInProgress})
	if err != nil {
		return
	}
	for _, t := range held {
		cl := store.Claim{TicketID: t.ID, Holder: sessionID, Fence: t.Fence}
		if _, err := c.store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: scaleplan.CrashReleaseReason}); err != nil {
			c.log.WarnContext(ctx, "crash release", "ticket", t.ID, "err", err)
			continue
		}
		c.maybeQuarantine(ctx, t.ID)
		c.stepEvent(ctx, c.config(), t)
	}
}

// maybeQuarantine defers and labels the ticket before adding host diagnostics.
func (c *Controller) maybeQuarantine(ctx context.Context, id string) {
	hist, err := store.History(ctx, c.store, id)
	if err != nil {
		return
	}
	var crashes scaleplan.TicketCrashes
	for _, h := range hist {
		crashes.Record(h.Op, h.Actor, h.Diff)
	}
	if !crashes.Quarantine() {
		return
	}
	until := crashes.Until(c.now())
	if _, err := c.store.Update(ctx, "controller", id, store.Update{DeferUntil: &until}); err != nil {
		c.log.ErrorContext(ctx, "quarantine", "ticket", id, "err", err)
		return
	}
	if err := store.AddLabel(ctx, c.store, "controller", id, scaleplan.QuarantineLabel); err != nil {
		c.log.ErrorContext(ctx, "quarantine label", "ticket", id, "err", err)
	}
	reasons := make(map[string]string, len(crashes))
	for _, session := range crashes {
		if ex, ok := host.ReadExit(c.root.SessionDir(session)); ok {
			reasons[session] = fmt.Sprintf("%s (code %d %s)", ex.Reason, ex.ExitCode, ex.Signal)
		}
	}
	_, _ = store.AddComment(ctx, c.store, "controller", id, crashes.Comment(id, until, reasons))
	c.log.WarnContext(ctx, "quarantined ticket", "ticket", id, "sessions", crashes)
}

// poolCrashed records a crashed session of pool, ended by reason, and
// pauses the pool when the crash limit is reached. The
// pause keeps the last reason and the pool's failed preflight checks
// (JOB-27), so attention and the finding detail name the error.
func (c *Controller) poolCrashed(pool, reason string) {
	if pool == "" || !c.poolCrashLocked(pool) {
		return
	}
	why := cmp.Or(strings.TrimSpace(reason), "sessions crash-looping")
	if hint := c.preflightHint(pool); hint != "" {
		why += "\nisolation preflight:\n" + hint
	}
	c.mu.Lock()
	if c.poolPauseReason == nil {
		c.poolPauseReason = map[string]string{}
	}
	c.poolPauseReason[pool] = why
	until := c.poolPausedUntil[pool]
	c.mu.Unlock()
	c.log.Warn("pool quarantined: sessions crash-looping", "pool", pool, "until", until, "err", why)
}

// preflightHint is the failed checks of pool's isolation preflight, or
// "" when the pool is not isolated or the host passes.
func (c *Controller) preflightHint(pool string) string {
	cfg := c.config()
	if cfg == nil {
		return ""
	}
	spec, ok := c.preflightSpec(cfg, pool)
	if !ok {
		return ""
	}
	check := c.opt.Preflight
	if check == nil {
		check = host.Preflight
	}
	rep, err := check(spec)
	if err != nil || rep.OK() {
		return ""
	}
	var failed host.PreflightReport
	for _, ch := range rep.Checks {
		if !ch.OK {
			failed.Checks = append(failed.Checks, ch)
		}
	}
	return failed.String()
}

// poolPauseWhy is the reason pool was paused for crash-looping.
func (c *Controller) poolPauseWhy(pool string) string {
	return cmp.Or(c.poolPauseReason[pool], "sessions crash-looping")
}

// poolCrashLocked logs a crash and reports whether it paused the pool.
func (c *Controller) poolCrashLocked(pool string) bool {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	recent, pause := scaleplan.PoolCrash(c.poolCrashLog[pool], now)
	c.poolCrashLog[pool] = recent
	if pause {
		c.poolPausedUntil[pool] = now.Add(poolPause)
	}
	return pause
}

// poolPaused reports whether the supervisor should start no sessions for pool.
func (c *Controller) poolPaused(pool string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.poolQuarantined[pool]; ok {
		return true
	}
	return c.now().Before(c.poolPausedUntil[pool])
}

// quarantinePool pauses pool until reload or unquarantine after a
// permanent spawn error (#146), and files one open escalation per pool.
// Retrying would hit the same bad path every time.
func (c *Controller) quarantinePool(ctx context.Context, pool, reason string) {
	if pool == "" {
		return
	}
	if !c.setQuarantine(pool, reason) {
		c.log.WarnContext(ctx, "pool quarantined: permanent spawn error", "pool", pool, "err", reason)
	}
	c.ensurePoolEscalation(ctx, pool, reason)
}

// setQuarantine records pool's permanent quarantine and reports whether
// it was quarantined already.
func (c *Controller) setQuarantine(pool, reason string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, already := c.poolQuarantined[pool]
	c.poolQuarantined[pool] = reason
	return already
}

// ensurePoolEscalation files "Pool <name> quarantined: <error>" unless an
// open one for the pool exists.
func (c *Controller) ensurePoolEscalation(ctx context.Context, pool, reason string) {
	for _, st := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
		seen, err := c.store.List(ctx, store.Filter{MetaPack: poolMetaPack, MetaKey: "name", MetaValue: pool, Status: st, Limit: 1})
		if err != nil || len(seen) > 0 {
			return
		}
	}
	cfg := c.config()
	escalation, err := scaleplan.PoolEscalation(cfg, pool, reason)
	if err != nil {
		return
	}
	prio := 1
	t, err := store.Create(ctx, c.store, "controller", store.NewTicket{
		Project: escalation.Project, Kind: domain.KindTask, Title: attention.ClipTitle(escalation.Title),
		Body: escalation.Body, Priority: &prio, Pool: escalation.Pool, Labels: []string{"needs-human"}, Meta: escalation.Meta,
	})
	if err != nil {
		c.log.ErrorContext(ctx, "create pool escalation", "pool", pool, "err", err)
		return
	}
	c.log.InfoContext(ctx, "pool escalation filed", "pool", pool, "ticket", t.ID)
	c.ensureEscalationChat(ctx, cfg, t)
}

// unquarantinePools clears permanent quarantines: all of them, or one by
// name.
func (c *Controller) unquarantinePools(pool string) []string {
	return c.unquarantineExcept(pool, nil)
}

// unquarantineExcept is unquarantinePools keeping the pools in keep: a
// reload clears every quarantine (the config may be fixed) but the ones
// its preflight just set.
func (c *Controller) unquarantineExcept(pool string, keep map[string]string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for p := range c.poolQuarantined {
		if _, kept := keep[p]; !kept && (pool == "" || p == pool) {
			delete(c.poolQuarantined, p)
			delete(c.poolPausedUntil, p)
			delete(c.poolPauseReason, p)
			out = append(out, p)
		}
	}
	if pool != "" {
		delete(c.poolPausedUntil, pool)
		delete(c.poolPauseReason, pool)
		c.poolCrashLog[pool] = nil
	}
	return out
}

func (c *Controller) poolUnquarantine(ctx context.Context, sc scope, p rpc.PoolParams) (any, error) {
	if err := c.requireGrant(sc, "pool-unquarantine", "pool unquarantine"); err != nil {
		return nil, err
	}
	if _, ok := c.config().Pools[p.Pool]; !ok {
		return nil, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
	}
	c.unquarantinePools(p.Pool)
	c.clearOutages(p.Pool)
	c.log.InfoContext(ctx, "pool unquarantined", "pool", p.Pool)
	return c.poolStatus(), nil
}

// poolStatus lists pools that are quarantined or paused.
func (c *Controller) poolStatus() rpc.PoolStatusResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	res := rpc.PoolStatusResult{Quarantined: map[string]string{}, Paused: map[string]time.Time{}}
	maps.Copy(res.Quarantined, c.poolQuarantined)
	now := c.now()
	for p, until := range c.poolPausedUntil {
		if now.Before(until) {
			res.Paused[p] = until
		}
	}
	res.Outages = c.outageStatusLocked()
	return res
}

// poolShow explains a pool's merged sandbox and isolation (JOB-83).
func (c *Controller) poolShow(_ context.Context, sc scope, p rpc.PoolShowParams) (any, error) {
	if err := c.requireGrant(sc, "pool-list", "pool show"); err != nil {
		return nil, err
	}
	cfg := c.config()
	pool, ok := cfg.Pools[p.Pool]
	if !ok {
		return nil, fmt.Errorf("%w: pool %q", domain.ErrNotFound, p.Pool)
	}
	return rpc.PoolShowResult{
		Pool: p.Pool, Agent: pool.Agent, Project: pool.Project, Labels: pool.Labels,
		Sandbox: cfg.ExplainSandbox(p.Pool), Isolation: cfg.ExplainIsolation(p.Pool),
	}, nil
}

func (c *Controller) poolList(ctx context.Context, sc scope, p rpc.PoolListParams) (any, error) {
	if err := c.requireGrant(sc, "pool-list", "pool list"); err != nil {
		return nil, err
	}
	res := c.poolStatusCtx(ctx)
	if len(p.Label) == 0 {
		return res, nil
	}
	// Quarantined and paused pools not in the filter go too, so a
	// filtered view shows only its own.
	keep := map[string]bool{}
	cfg := c.config()
	for name, pool := range cfg.Pools {
		if pool.HasLabels(p.Label) {
			keep[name] = true
		}
	}
	res.Pools = slices.DeleteFunc(res.Pools, func(s rpc.PoolScale) bool { return !keep[s.Name] })
	maps.DeleteFunc(res.Quarantined, func(name, _ string) bool { return !keep[name] })
	maps.DeleteFunc(res.Paused, func(name string, _ time.Time) bool { return !keep[name] })
	maps.DeleteFunc(res.Outages, func(name string, _ rpc.PoolOutage) bool { return !keep[name] })
	return res, nil
}
