package poolservice

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// CrashRelease checks each released ticket for repeated session crashes.
func (c *Service) CrashRelease(ctx context.Context, sessionID string) {
	held, err := c.d.Store.List(ctx, store.Filter{Holder: sessionID, Status: domain.StatusInProgress})
	if err != nil {
		return
	}
	for _, t := range held {
		cl := store.Claim{TicketID: t.ID, Holder: sessionID, Fence: t.Fence}
		if _, err := c.d.Store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: scaleplan.CrashReleaseReason}); err != nil {
			c.d.Log.WarnContext(ctx, "crash release", "ticket", t.ID, "err", err)
			continue
		}
		c.maybeQuarantine(ctx, t.ID)
		c.d.StepEvent(ctx, c.d.Config(), t)
	}
}

// maybeQuarantine defers and labels the ticket before adding host diagnostics.
func (c *Service) maybeQuarantine(ctx context.Context, id string) {
	hist, err := store.History(ctx, c.d.Store, id)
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
	until := crashes.Until(c.d.Now())
	if _, err := c.d.Store.Update(ctx, "controller", id, store.Update{DeferUntil: &until}); err != nil {
		c.d.Log.ErrorContext(ctx, "quarantine", "ticket", id, "err", err)
		return
	}
	if err := store.AddLabel(ctx, c.d.Store, "controller", id, scaleplan.QuarantineLabel); err != nil {
		c.d.Log.ErrorContext(ctx, "quarantine label", "ticket", id, "err", err)
	}
	reasons := make(map[string]string, len(crashes))
	for _, session := range crashes {
		if reason, ok := c.d.Sessions.ExitReason(session); ok {
			reasons[session] = reason
		}
	}
	_, _ = store.AddComment(ctx, c.d.Store, "controller", id, crashes.Comment(id, until, reasons))
	c.d.Log.WarnContext(ctx, "quarantined ticket", "ticket", id, "sessions", crashes)
}

// PoolCrashed records a crashed session of pool, ended by reason, and
// pauses the pool when the crash limit is reached. The
// pause keeps the last reason and the pool's failed preflight checks
// (JOB-27), so attention and the finding detail name the error.
func (c *Service) PoolCrashed(pool, reason string) {
	if pool == "" || !c.d.Scheduler.RecordCrash(pool, c.d.Now()) {
		return
	}
	why := cmp.Or(strings.TrimSpace(reason), "sessions crash-looping")
	if hint := c.preflightHint(pool); hint != "" {
		why += "\nisolation preflight:\n" + hint
	}
	until := c.d.Scheduler.SetPauseReason(pool, why)
	c.d.Log.Warn("pool quarantined: sessions crash-looping", "pool", pool, "until", until, "err", why)
}

// preflightHint is the failed checks of pool's isolation preflight, or
// "" when the pool is not isolated or the host passes.
func (c *Service) preflightHint(pool string) string {
	cfg := c.d.Config()
	if cfg == nil {
		return ""
	}
	spec, ok := c.PreflightSpec(cfg, pool)
	if !ok {
		return ""
	}
	rep, err := c.d.Preflight(spec)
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

// QuarantinePool pauses pool until reload or unquarantine after a
// permanent spawn error (#146), and files one open escalation per pool.
// Retrying would hit the same bad path every time.
func (c *Service) QuarantinePool(ctx context.Context, pool, reason string) {
	if pool == "" {
		return
	}
	if !c.d.Scheduler.Quarantine(pool, reason) {
		c.d.Log.WarnContext(ctx, "pool quarantined: permanent spawn error", "pool", pool, "err", reason)
	}
	c.EnsurePoolEscalation(ctx, pool, reason)
}

// EnsurePoolEscalation files "Pool <name> quarantined: <error>" unless an
// open one for the pool exists.
func (c *Service) EnsurePoolEscalation(ctx context.Context, pool, reason string) {
	for _, st := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
		seen, err := c.d.Store.List(ctx, store.Filter{MetaPack: scaleplan.PoolMetaPack, MetaKey: "name", MetaValue: pool, Status: st, Limit: 1})
		if err != nil || len(seen) > 0 {
			return
		}
	}
	cfg := c.d.Config()
	escalation, err := scaleplan.PoolEscalation(cfg, pool, reason)
	if err != nil {
		return
	}
	prio := 1
	t, err := store.Create(ctx, c.d.Store, "controller", store.NewTicket{
		Project: escalation.Project, Kind: domain.KindTask, Title: attention.ClipTitle(escalation.Title),
		Body: escalation.Body, Priority: &prio, Pool: escalation.Pool, Labels: []string{"needs-human"}, Meta: escalation.Meta,
	})
	if err != nil {
		c.d.Log.ErrorContext(ctx, "create pool escalation", "pool", pool, "err", err)
		return
	}
	c.d.Log.InfoContext(ctx, "pool escalation filed", "pool", pool, "ticket", t.ID)
	c.d.EscalationChat(ctx, cfg, t)
}

// Unquarantine clears both the scheduler pause and the pool's outage.
func (c *Service) Unquarantine(ctx context.Context, p rpc.PoolParams) (rpc.PoolStatusResult, error) {
	if _, ok := c.d.Config().Pools[p.Pool]; !ok {
		return rpc.PoolStatusResult{}, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
	}
	c.d.Scheduler.Unquarantine(p.Pool)
	c.d.Outages.Clear(p.Pool)
	c.d.Log.InfoContext(ctx, "pool unquarantined", "pool", p.Pool)
	return c.poolStatus(), nil
}

// poolStatus lists pools that are quarantined or paused.
func (c *Service) poolStatus() rpc.PoolStatusResult {
	health := c.d.Scheduler.Health(c.d.Now())
	res := rpc.PoolStatusResult{Quarantined: health.Quarantined, Paused: map[string]time.Time{}}
	for pool, pause := range health.Paused {
		res.Paused[pool] = pause.Until
	}
	res.Outages = c.d.Outages.Status()
	return res
}

// Show explains a pool's merged sandbox and isolation (JOB-83).
func (c *Service) Show(p rpc.PoolShowParams) (rpc.PoolShowResult, error) {
	cfg := c.d.Config()
	pool, ok := cfg.Pools[p.Pool]
	if !ok {
		return rpc.PoolShowResult{}, fmt.Errorf("%w: pool %q", domain.ErrNotFound, p.Pool)
	}
	return rpc.PoolShowResult{
		Pool: p.Pool, Agent: pool.Agent, Project: pool.Project, Labels: pool.Labels,
		Sandbox: cfg.ExplainSandbox(p.Pool), Isolation: cfg.ExplainIsolation(p.Pool),
	}, nil
}

// List returns scaling and health for pools matching every requested label.
func (c *Service) List(ctx context.Context, p rpc.PoolListParams) rpc.PoolStatusResult {
	res := c.poolStatusCtx(ctx)
	if len(p.Label) == 0 {
		return res
	}
	// Quarantined and paused pools not in the filter go too, so a
	// filtered view shows only its own.
	keep := map[string]bool{}
	cfg := c.d.Config()
	for name, pool := range cfg.Pools {
		if pool.HasLabels(p.Label) {
			keep[name] = true
		}
	}
	res.Pools = slices.DeleteFunc(res.Pools, func(s rpc.PoolScale) bool { return !keep[s.Name] })
	maps.DeleteFunc(res.Quarantined, func(name, _ string) bool { return !keep[name] })
	maps.DeleteFunc(res.Paused, func(name string, _ time.Time) bool { return !keep[name] })
	maps.DeleteFunc(res.Outages, func(name string, _ rpc.PoolOutage) bool { return !keep[name] })
	return res
}
