package control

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

const (
	// scaleFile persists manual scale targets and pool drains in the root,
	// so a controller restart keeps them.
	scaleFile            = "scale.json"
	resolutionScaledDown = "scaled_down"
)

// scaleState is scaleFile.
type scaleState struct {
	Targets map[string]int `json:"targets,omitempty"`
	Drained []string       `json:"drained,omitempty"`
}

// loadScale reads scaleFile into c.sched.scaleTargets and c.sched.drained.
func (c *Controller) loadScale() {
	path := filepath.Join(c.root.Dir, scaleFile)
	b, err := os.ReadFile(path)
	var st scaleState
	if err == nil {
		err = json.Unmarshal(b, &st)
	}
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			c.log.Warn("scale: state unreadable, starting with none", "file", path, "err", err)
		}
		return
	}
	c.sched.mu.Lock()
	defer c.sched.mu.Unlock()
	maps.Copy(c.sched.scaleTargets, st.Targets)
	for _, p := range st.Drained {
		c.sched.drained[p] = true
	}
}

// saveScaleLocked writes scaleFile. Caller holds c.mu.
func (c *scheduler) saveScaleLocked(root string) error {
	st := scaleState{Targets: c.scaleTargets, Drained: slices.Sorted(maps.Keys(c.drained))}
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	path := filepath.Join(root, scaleFile)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// reconcile is the desired-state loop: per ticket pool, compute desired,
// cordon or uncordon, then start sessions within the brakes and host cap.
func (c *Controller) reconcile(ctx context.Context, cfg *config.Config, held map[string]bool) {
	now := c.now()
	backingOff := c.backingOffPools()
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
		if len(parked) > 0 && !c.sched.poolDrained(name) {
			hostFree := -1
			if cfg.Limits.MaxSessions > 0 {
				hostFree = max(cfg.Limits.MaxSessions-c.hostCounted(ctx, cfg), 0)
			}
			if c.resumeReady(ctx, name, p, len(sessions), hostFree, parked) > 0 {
				if sessions, working, parked, err = c.scaleSessions(ctx, name, held); err != nil {
					continue
				}
			}
		}
		starts.Open += len(sessions)
		if p.MaxSessions == 0 {
			continue // manual sessions only
		}
		ready, keyReady, err := sessionrun.ScaleDemand(ctx, c.store.List, name, p, parked)
		if err != nil {
			continue
		}
		desired := c.sched.desired(name, p, ready+working, len(sessions), now)
		c.metrics.PoolDesired.Record(ctx, int64(desired), metric.WithAttributes(telemetry.AttrPool.String(name)))
		cordoned, _ := scaleplan.Rotation(sessions)
		c.metrics.PoolCordoned.Record(ctx, int64(cordoned), metric.WithAttributes(telemetry.AttrPool.String(name)))
		if c.sched.poolDrained(name) {
			continue // the drain path ends its sessions as drained
		}
		plan, keys := scaleplan.Reconcile(desired, keyReady, sessions)
		apply := func(op string, ids []string, cd *domain.Cordon) {
			for _, id := range ids {
				if err := c.setCordon(ctx, "controller", id, cd); err != nil {
					c.log.WarnContext(ctx, "scale: "+op, "session", id, "err", err)
					continue
				}
				c.scaleEvent(ctx, name, op, id, desired)
			}
		}
		apply("cordon", plan.Cordon, &domain.Cordon{Reason: domain.CordonScale, By: "controller", At: now})
		apply("uncordon", plan.Uncordon, nil)
		// Backoff (rate limit), a crash-loop pause, a host outage and spawn
		// quarantine block scale up only: they never cordon.
		if plan.Start > 0 && !backingOff[name] && !c.sched.poolPaused(name, c.now()) && !c.outages.poolOutaged(name) {
			starts.Request(name, p.Priority, plan.Start, c.slotCapacity(ctx, cfg, name), keys)
		}
	}
	for _, grant := range starts.Grants(cfg.Limits.MaxSessions) {
		name := grant.Pool
		p := cfg.Pools[name]
		for i := range grant.Count {
			if _, err := c.newSession(ctx, cfg, "controller", p.Project, name, p.Agent, "", "", "", grant.Repo(i)); err != nil {
				c.log.ErrorContext(ctx, "start session", "pool", name, "err", err)
				break
			}
			c.scaleEvent(ctx, name, "up", "", c.sched.poolScale(name))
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
func (c *Controller) scaleSessions(ctx context.Context, pool string, held map[string]bool) (sessions []scaleplan.Session, working int, parked []parkedSession, err error) {
	if held == nil {
		if held, err = c.heldSet(ctx); err != nil {
			return nil, 0, nil, err
		}
	}
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
	if err != nil {
		return nil, 0, nil, err
	}
	sessions, working, parked = scaleplan.Classify(open, held)
	return sessions, working, parked, nil
}

// warmFloor is how many open sessions of pool are kept past idle_timeout:
// the manual target when set, else min_sessions. 0 when drained.
func (c *Controller) warmFloor(pool string) int {
	p, ok := c.config().Pools[pool]
	if !ok {
		return 0
	}
	c.sched.mu.Lock()
	defer c.sched.mu.Unlock()
	return c.sched.scaleOverrideLocked(pool, p).WarmFloor(p)
}

// keepWarm reports whether an idle session of pool should outlive its
// idle timeout: the pool's sessions in rotation are at or below the floor.
func (c *Controller) keepWarm(ctx context.Context, pool string) bool {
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

// setCordon writes a session's cordon (nil lifts it) with a revision check,
// so a concurrent fields write by the runner is not lost.
func (c *Controller) setCordon(ctx context.Context, actor, id string, cd *domain.Cordon) error {
	err := c.editSession(ctx, ctx, actor, id, func(f *domain.SessionFields) { f.Cordoned = cd })
	if err == nil {
		c.super.wakeRunner(id)
	}
	return err
}

// wakeRunner ends a runner's idle wait so it sees a cordon change, or a
// new message (#603), now instead of at its next poll.
func (c *supervisor) wakeRunner(id string) {
	if r := c.lookup(id); r != nil {
		notify(r.restartWake)
	}
}

// sessionCordon reads a session's cordon from the store; nil when in
// rotation or unreadable.
func (c *Controller) sessionCordon(ctx context.Context, id string) *domain.Cordon {
	_, f, err := c.loadSession(ctx, id)
	if err != nil {
		return nil
	}
	return f.Cordoned
}

// scaleEvent counts a scale change and publishes it on events.subscribe.
func (c *Controller) scaleEvent(ctx context.Context, pool, op, session string, desired int) {
	c.metrics.ScaleEvents.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(pool), telemetry.AttrReason.String(op)))
	c.log.InfoContext(ctx, "pool scale", "pool", pool, "op", op, "session", session, "desired", desired)
	c.events.Publish([]rpc.Event{{Kind: rpc.EventKindPool, Op: op, Pool: pool, ID: session, Desired: desired, Time: c.now()}})
}

// poolScaleRPC sets or clears a pool's manual target (pool scale).
func (c *Controller) poolScaleRPC(ctx context.Context, sc scope, p rpc.PoolScaleParams) (any, error) {
	if err := c.requireGrant(sc, "pool-scale", "pool scale"); err != nil {
		return nil, err
	}
	pool, ok := c.config().Pools[p.Pool]
	if !ok {
		return nil, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
	}
	if pool.Chat() {
		return nil, fmt.Errorf("%w: pool %s is a chat pool; it does not scale", domain.ErrInvalid, p.Pool)
	}
	if !p.Auto && (p.Target == nil || *p.Target < 0) {
		return nil, fmt.Errorf("%w: give a target >= 0 or auto", domain.ErrInvalid)
	}
	c.sched.mu.Lock()
	if p.Auto {
		delete(c.sched.scaleTargets, p.Pool)
	} else {
		c.sched.scaleTargets[p.Pool] = *p.Target
	}
	err := c.sched.saveScaleLocked(c.root.Dir)
	c.sched.mu.Unlock()
	if err != nil {
		return nil, fmt.Errorf("save %s: %w", scaleFile, err)
	}
	op, d := "manual", 0
	if p.Auto {
		op = "auto"
	} else {
		d = min(*p.Target, pool.MaxSessions)
	}
	c.scaleEvent(ctx, p.Pool, op, "", d)
	return c.poolStatusCtx(ctx), nil
}

// sessionCordonRPC cordons, uncordons or drains one session.
func (c *Controller) sessionCordonRPC(ctx context.Context, sc scope, p rpc.SessionCordonParams) (any, error) {
	if err := c.requireGrant(sc, "session-cordon", "session cordon"); err != nil {
		return nil, err
	}
	t, err := c.openSessionTicket(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	var cd *domain.Cordon
	op := "uncordon"
	if !p.Uncordon {
		reason := domain.CordonManual
		if p.Drain {
			reason = domain.CordonDrain
		}
		cd = &domain.Cordon{Reason: reason, By: sc.actor, At: c.now()}
		op = "cordon"
	}
	if err := c.setCordon(ctx, sc.actor, p.ID, cd); err != nil {
		return nil, err
	}
	c.scaleEvent(ctx, t.Pool, op, p.ID, c.sched.poolScale(t.Pool))
	return c.sessionInfo(ctx, p.ID)
}

// poolStatusCtx is poolStatus plus each ticket pool's scale columns.
func (c *Controller) poolStatusCtx(ctx context.Context) rpc.PoolStatusResult {
	res := c.poolStatus()
	cfg := c.config()
	for _, name := range slices.Sorted(maps.Keys(cfg.Pools)) {
		p := cfg.Pools[name]
		if p.Chat() {
			continue
		}
		row := rpc.PoolScale{
			Name: name, Project: p.Project, Labels: p.Labels, Min: p.MinSessions, Max: p.MaxSessions, Priority: p.Priority,
		}
		c.sched.mu.Lock()
		row.Desired = c.sched.scaleViews[name]
		row.Drained = c.sched.drained[drainAll] || c.sched.drained[name]
		if t, ok := c.sched.scaleTargets[name]; ok {
			row.Target = &t
		}
		c.sched.mu.Unlock()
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

// checkAssign refuses to pre-assign work to a cordoned session unless
// forced: it would sit unclaimed, or keep a scaled-down session alive.
func (c *Controller) checkAssign(ctx context.Context, holder string, force bool) error {
	if holder == "" || force {
		return nil
	}
	if cd := c.sessionCordon(ctx, holder); cd != nil {
		return fmt.Errorf("%w: session %s is cordoned (%s); pass --force to assign anyway", domain.ErrConflict, holder, cd.Reason)
	}
	return nil
}

// cordonedWork is what a cordoned session may still take: its in-progress
// ticket, then a ticket pre-assigned to it (only with --force). Zero id
// means nothing.
func (c *Controller) cordonedWork(ctx context.Context, id string) string {
	for _, st := range []domain.Status{domain.StatusInProgress, domain.StatusOpen} {
		held, err := c.store.List(ctx, store.Filter{Holder: id, Status: st, Limit: 1})
		if err == nil && len(held) > 0 {
			return held[0].ID
		}
	}
	return ""
}
