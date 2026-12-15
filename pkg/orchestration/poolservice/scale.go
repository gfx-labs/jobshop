package poolservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Pool scaling (#281). Each tick the supervisor computes a desired session
// count per ticket pool and reconciles toward it: it starts sessions up to
// desired, and cordons the surplus instead of stopping it. A cordoned
// session claims nothing new, finishes what it holds and then ends.

// scaleFile persists manual scale targets and pool drains in the root,
// so a controller restart keeps them.
const scaleFile = "scale.json"

// LoadScale restores manual targets and drains before the first pass.
func (c *Service) LoadScale() {
	path := filepath.Join(c.d.Root.Dir, scaleFile)
	b, err := os.ReadFile(path)
	var st scaleplan.Overrides
	if err == nil {
		err = json.Unmarshal(b, &st)
	}
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			c.d.Log.Warn("scale: state unreadable, starting with none", "file", path, "err", err)
		}
		return
	}
	c.d.Scheduler.Restore(st)
}

// saveScale runs under the scheduler lock, serializing writes to scaleFile.
func (c *Service) saveScale(st scaleplan.Overrides) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	path := filepath.Join(c.d.Root.Dir, scaleFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Reconcile is the desired-state loop: per ticket pool, compute desired,
// cordon or uncordon, then start sessions within the brakes and host cap.
func (c *Service) Reconcile(ctx context.Context, cfg *config.Config, held map[string]bool) {
	now := c.d.Now()
	backingOff := c.d.Sessions.BackingOff()
	var starts scaleplan.Starts
	for _, name := range slices.Sorted(maps.Keys(cfg.Pools)) {
		p := cfg.Pools[name]
		if p.Chat() {
			continue // chat sessions are started by session.send
		}
		sessions, working, parked, err := c.scaleSessions(ctx, name, held)
		if err != nil {
			continue
		}
		// Suspended single-use sessions (JOB-189) have no host and take no
		// slot. Resume the ready ones, oldest first. A resume may take the
		// pool one over max_sessions, never past the host limit.
		if len(parked) > 0 && !c.d.Scheduler.Drained(name) {
			hostFree := -1
			if cfg.Limits.MaxSessions > 0 {
				hostFree = max(cfg.Limits.MaxSessions-c.d.Sessions.HostCounted(ctx, cfg), 0)
			}
			if c.d.Sessions.ResumeReady(ctx, name, p, len(sessions), hostFree, parked) > 0 {
				if sessions, working, parked, err = c.scaleSessions(ctx, name, held); err != nil {
					continue
				}
			}
		}
		starts.Open += len(sessions)
		if p.MaxSessions == 0 {
			continue // manual sessions only
		}
		ready, keyReady, err := sessionrun.ScaleDemand(ctx, c.d.Store.List, name, p, parked)
		if err != nil {
			continue
		}
		desired := c.d.Scheduler.Recommend(name, p, ready+working, len(sessions), now)
		c.d.Metrics.PoolDesired.Record(ctx, int64(desired), metric.WithAttributes(telemetry.AttrPool.String(name)))
		cordoned, _ := scaleplan.Rotation(sessions)
		c.d.Metrics.PoolCordoned.Record(ctx, int64(cordoned), metric.WithAttributes(telemetry.AttrPool.String(name)))
		if c.d.Scheduler.Drained(name) {
			continue // the drain path ends its sessions as drained
		}
		plan, keys := scaleplan.Reconcile(desired, keyReady, sessions)
		apply := func(op string, ids []string, cd *domain.Cordon) {
			for _, id := range ids {
				if err := c.d.Sessions.SetCordon(ctx, "controller", id, cd); err != nil {
					c.d.Log.WarnContext(ctx, "scale: "+op, "session", id, "err", err)
					continue
				}
				c.ScaleEvent(ctx, name, op, id, desired)
			}
		}
		apply("cordon", plan.Cordon, &domain.Cordon{Reason: domain.CordonScale, By: "controller", At: now})
		apply("uncordon", plan.Uncordon, nil)
		// Backoff (rate limit), a crash-loop pause, a host outage and spawn
		// quarantine block scale up only: they never cordon.
		if plan.Start > 0 && !backingOff[name] && !c.d.Scheduler.Paused(name, c.d.Now()) && !c.d.Outages.Paused(name) {
			starts.Request(name, p.Priority, plan.Start, c.d.Sessions.SlotCapacity(ctx, cfg, name), keys)
		}
	}
	for _, grant := range starts.Grants(cfg.Limits.MaxSessions) {
		name := grant.Pool
		for i := range grant.Count {
			if err := c.d.Sessions.Start(ctx, cfg, name, grant.Repo(i)); err != nil {
				c.d.Log.ErrorContext(ctx, "start session", "pool", name, "err", err)
				break
			}
			c.ScaleEvent(ctx, name, "up", "", c.d.Scheduler.View(name).Desired)
		}
	}
}

// scaleSessions lists a pool's open sessions and how many hold a ticket.
// Idle is read before the caller reads ready: a claim in between then
// drops the ticket from ready instead of counting it twice (#102).
// Suspended sessions take no slot (JOB-189): they are not in the list.
// Those parked on a ticket come back as parked.
//
// held is the holders of the in-progress tickets (heldSet), read once per
// pass so N sessions cost one query, not N (JOB-197). Nil reads it here,
// for a caller outside the pass.
func (c *Service) scaleSessions(ctx context.Context, pool string, held map[string]bool) (sessions []scaleplan.Session, working int, parked []scaleplan.Parked, err error) {
	if held == nil {
		if held, err = c.heldSet(ctx); err != nil {
			return nil, 0, nil, err
		}
	}
	open, err := c.d.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
	if err != nil {
		return nil, 0, nil, err
	}
	sessions, working, parked = scaleplan.Classify(open, held)
	return sessions, working, parked, nil
}

// warmFloor is how many open sessions of pool are kept past idle_timeout:
// the manual target when set, else min_sessions. 0 when drained.
func (c *Service) warmFloor(pool string) int {
	p, ok := c.d.Config().Pools[pool]
	if !ok {
		return 0
	}
	return c.d.Scheduler.WarmFloor(pool, p)
}

// KeepWarm reports whether an idle session of pool should outlive its
// idle timeout: the pool's sessions in rotation are at or below the floor.
func (c *Service) KeepWarm(ctx context.Context, pool string) bool {
	floor := c.warmFloor(pool)
	if floor == 0 {
		return false
	}
	sessions, _, _, err := c.scaleSessions(ctx, pool, nil)
	if err != nil {
		return false
	}
	cordoned, _ := scaleplan.Rotation(sessions)
	return len(sessions)-cordoned <= floor
}

// ScaleEvent counts a scale change and publishes it on events.subscribe.
func (c *Service) ScaleEvent(ctx context.Context, pool, op, session string, desired int) {
	c.d.Metrics.ScaleEvents.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(pool), telemetry.AttrReason.String(op)))
	c.d.Log.InfoContext(ctx, "pool scale", "pool", pool, "op", op, "session", session, "desired", desired)
	c.d.Publish([]rpc.Event{{Kind: rpc.EventKindPool, Op: op, Pool: pool, ID: session, Desired: desired, Time: c.d.Now()}})
}

// Scale sets or clears a pool's manual target (pool scale).
func (c *Service) Scale(ctx context.Context, p rpc.PoolScaleParams) (rpc.PoolStatusResult, error) {
	pool, ok := c.d.Config().Pools[p.Pool]
	if !ok {
		return rpc.PoolStatusResult{}, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
	}
	if pool.Chat() {
		return rpc.PoolStatusResult{}, fmt.Errorf("%w: pool %s is a chat pool; it does not scale", domain.ErrInvalid, p.Pool)
	}
	op, d := "auto", 0
	if p.Auto {
		p.Target = nil
	} else {
		if p.Target == nil || *p.Target < 0 {
			return rpc.PoolStatusResult{}, fmt.Errorf("%w: give a target >= 0 or auto", domain.ErrInvalid)
		}
		op, d = "manual", min(*p.Target, pool.MaxSessions)
	}
	if err := c.d.Scheduler.SetTarget(p.Pool, p.Target, c.saveScale); err != nil {
		return rpc.PoolStatusResult{}, fmt.Errorf("save %s: %w", scaleFile, err)
	}
	c.ScaleEvent(ctx, p.Pool, op, "", d)
	return c.poolStatusCtx(ctx), nil
}

// Cordon cordons, uncordons or drains one session.
func (c *Service) Cordon(ctx context.Context, actor string, p rpc.SessionCordonParams) (rpc.SessionInfo, error) {
	t, err := c.d.Sessions.OpenTicket(ctx, p.ID)
	if err != nil {
		return rpc.SessionInfo{}, err
	}
	var cd *domain.Cordon
	op := "uncordon"
	if !p.Uncordon {
		reason := domain.CordonManual
		if p.Drain {
			reason = domain.CordonDrain
		}
		cd = &domain.Cordon{Reason: reason, By: actor, At: c.d.Now()}
		op = "cordon"
	}
	if err := c.d.Sessions.SetCordon(ctx, actor, p.ID, cd); err != nil {
		return rpc.SessionInfo{}, err
	}
	c.ScaleEvent(ctx, t.Pool, op, p.ID, c.d.Scheduler.View(t.Pool).Desired)
	return c.d.Sessions.Info(ctx, p.ID)
}

// poolStatusCtx is poolStatus plus each ticket pool's scale columns.
func (c *Service) poolStatusCtx(ctx context.Context) rpc.PoolStatusResult {
	res := c.poolStatus()
	cfg := c.d.Config()
	for _, name := range slices.Sorted(maps.Keys(cfg.Pools)) {
		p := cfg.Pools[name]
		if p.Chat() {
			continue
		}
		row := rpc.PoolScale{
			Name: name, Project: p.Project, Labels: p.Labels, Min: p.MinSessions, Max: p.MaxSessions, Priority: p.Priority,
		}
		v := c.d.Scheduler.View(name)
		row.Desired, row.Drained, row.Target = v.Desired, v.Drained, v.Target
		if sessions, working, parked, err := c.scaleSessions(ctx, name, nil); err == nil {
			row.Open, row.Working, row.Parked = len(sessions), working, len(parked)
			row.Cordoned, row.Idle = scaleplan.Rotation(sessions)
		}
		res.Pools = append(res.Pools, row)
	}
	res.HostMax = cfg.Limits.MaxSessions
	res.Disabled = cfg.Disabled.Pools
	return res
}

// CheckAssign refuses to pre-assign work to a cordoned session unless
// forced: it would sit unclaimed, or keep a scaled-down session alive.
func (c *Service) CheckAssign(ctx context.Context, holder string, force bool) error {
	if holder == "" || force {
		return nil
	}
	if cd := c.d.Sessions.Cordon(ctx, holder); cd != nil {
		return fmt.Errorf("%w: session %s is cordoned (%s); pass --force to assign anyway", domain.ErrConflict, holder, cd.Reason)
	}
	return nil
}
