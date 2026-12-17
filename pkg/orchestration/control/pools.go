package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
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

// loadScale restores manual targets and drains before the first pass.
func (c *Controller) loadScale() {
	path := filepath.Join(c.root.Dir, scaleFile)
	b, err := os.ReadFile(path)
	var st scaleplan.Overrides
	if err == nil {
		err = json.Unmarshal(b, &st)
	}
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			c.log.Warn("scale: state unreadable, starting with none", "file", path, "err", err)
		}
		return
	}
	c.sched.Restore(st)
}

// saveScale runs under the scheduler lock, serializing writes to scaleFile.
func (c *Controller) saveScale(st scaleplan.Overrides) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	path := filepath.Join(c.root.Dir, scaleFile)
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
	backingOff := c.super.BackingOffPools()
	sessionsSvc := c.sessions()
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
		if len(parked) > 0 && !c.sched.Drained(name) {
			hostFree := -1
			if cfg.Limits.MaxSessions > 0 {
				hostFree = max(cfg.Limits.MaxSessions-sessionsSvc.HostCounted(ctx, cfg), 0)
			}
			if sessionsSvc.ResumeReady(ctx, name, p, len(sessions), hostFree, parked) > 0 {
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
		desired := c.sched.Recommend(name, p, ready+working, len(sessions), now)
		if c.metrics != nil {
			c.metrics.PoolDesired.Record(ctx, int64(desired), metric.WithAttributes(telemetry.AttrPool.String(name)))
			cordoned, _ := scaleplan.Rotation(sessions)
			c.metrics.PoolCordoned.Record(ctx, int64(cordoned), metric.WithAttributes(telemetry.AttrPool.String(name)))
		}
		if c.sched.Drained(name) {
			continue // the drain path ends its sessions as drained
		}
		plan, keys := scaleplan.Reconcile(desired, keyReady, sessions)
		apply := func(op string, ids []string, cd *domain.Cordon) {
			for _, id := range ids {
				if err := sessionsSvc.SetCordon(ctx, "controller", id, cd); err != nil {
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
		if plan.Start > 0 && !backingOff[name] && !c.sched.Paused(name, c.now()) && !c.outages.Paused(name) {
			starts.Request(name, p.Priority, plan.Start, sessionsSvc.SlotCapacity(ctx, cfg, name), keys)
		}
	}
	for _, grant := range starts.Grants(cfg.Limits.MaxSessions) {
		name := grant.Pool
		p := cfg.Pools[name]
		for i := range grant.Count {
			if _, err := sessionsSvc.NewSession(ctx, cfg, "controller", p.Project, name, p.Agent, "", "", "", grant.Repo(i)); err != nil {
				c.log.ErrorContext(ctx, "start session", "pool", name, "err", err)
				break
			}
			c.scaleEvent(ctx, name, "up", "", c.sched.View(name).Desired)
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
func (c *Controller) scaleSessions(ctx context.Context, pool string, held map[string]bool) (sessions []scaleplan.Session, working int, parked []scaleplan.Parked, err error) {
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
	return c.sched.WarmFloor(pool, p)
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

func (c *Controller) sessionCordon(ctx context.Context, id string) *domain.Cordon {
	return c.sessions().SessionCordon(ctx, id)
}

// scaleEvent counts a scale change and publishes it on events.subscribe.
func (c *Controller) scaleEvent(ctx context.Context, pool, op, session string, desired int) {
	if c.metrics != nil {
		c.metrics.ScaleEvents.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(pool), telemetry.AttrReason.String(op)))
	}
	c.log.InfoContext(ctx, "pool scale", "pool", pool, "op", op, "session", session, "desired", desired)
	if c.events != nil {
		c.events.Publish([]rpc.Event{{Kind: rpc.EventKindPool, Op: op, Pool: pool, ID: session, Desired: desired, Time: c.now()}})
	}
}

// poolScaleRPC sets or clears a pool's manual target (pool scale).
func (c *Controller) poolScaleRPC(ctx context.Context, sc scope, p rpc.PoolScaleParams) (any, error) {
	if err := c.requireGrant(sc, "pool-scale", "pool scale"); err != nil {
		return nil, err
	}
	pool, ok := c.config().Pools[p.Pool]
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
	if err := c.sched.SetTarget(p.Pool, p.Target, c.saveScale); err != nil {
		return rpc.PoolStatusResult{}, fmt.Errorf("save %s: %w", scaleFile, err)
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
		return rpc.SessionInfo{}, err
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
	if err := c.sessions().SetCordon(ctx, sc.actor, p.ID, cd); err != nil {
		return rpc.SessionInfo{}, err
	}
	c.scaleEvent(ctx, t.Pool, op, p.ID, c.sched.View(t.Pool).Desired)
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
		v := c.sched.View(name)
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

// drainPools marks pools drained: desired becomes 0, the supervisor starts
// no sessions for them and their sessions claim no new tickets, ending once
// they hold nothing. The state is saved in scale.json, so it survives a
// controller restart (#281).
func (c *Controller) drainPools(ctx context.Context, sc scope, p rpc.DrainParams) (any, error) {
	if err := c.requireGrant(sc, "drain", "drain"); err != nil {
		return nil, err
	}
	if p.Pool != "" {
		if _, ok := c.config().Pools[p.Pool]; !ok {
			return rpc.DrainResult{}, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
		}
	}
	out, err := c.sched.SetDrain(p.Pool, !p.Undrain, c.saveScale)
	if err != nil {
		return rpc.DrainResult{}, fmt.Errorf("save %s: %w", scaleFile, err)
	}
	c.log.InfoContext(ctx, "drain changed", "pool", cmp.Or(p.Pool, scaleplan.DrainAll), "undrain", p.Undrain, "drained", out)
	return rpc.DrainResult{Drained: out}, nil
}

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
	if pool == "" || !c.sched.RecordCrash(pool, c.now()) {
		return
	}
	why := cmp.Or(strings.TrimSpace(reason), "sessions crash-looping")
	if hint := c.preflightHint(pool); hint != "" {
		why += "\nisolation preflight:\n" + hint
	}
	until := c.sched.SetPauseReason(pool, why)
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
	rep, err := c.preflightFn()(spec)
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

// quarantinePool pauses pool until reload or unquarantine after a
// permanent spawn error (#146), and files one open escalation per pool.
// Retrying would hit the same bad path every time.
func (c *Controller) quarantinePool(ctx context.Context, pool, reason string) {
	if pool == "" {
		return
	}
	if !c.sched.Quarantine(pool, reason) {
		c.log.WarnContext(ctx, "pool quarantined: permanent spawn error", "pool", pool, "err", reason)
	}
	c.ensurePoolEscalation(ctx, pool, reason)
}

// ensurePoolEscalation files "Pool <name> quarantined: <error>" unless an
// open one for the pool exists.
func (c *Controller) ensurePoolEscalation(ctx context.Context, pool, reason string) {
	for _, st := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
		seen, err := c.store.List(ctx, store.Filter{MetaPack: scaleplan.PoolMetaPack, MetaKey: "name", MetaValue: pool, Status: st, Limit: 1})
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

// poolUnquarantine clears both the scheduler pause and the pool's outage.
func (c *Controller) poolUnquarantine(ctx context.Context, sc scope, p rpc.PoolParams) (any, error) {
	if err := c.requireGrant(sc, "pool-unquarantine", "pool unquarantine"); err != nil {
		return nil, err
	}
	if _, ok := c.config().Pools[p.Pool]; !ok {
		return rpc.PoolStatusResult{}, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Pool)
	}
	c.sched.Unquarantine(p.Pool)
	c.outages.Clear(p.Pool)
	c.log.InfoContext(ctx, "pool unquarantined", "pool", p.Pool)
	return c.poolStatus(), nil
}

// poolStatus lists pools that are quarantined or paused.
func (c *Controller) poolStatus() rpc.PoolStatusResult {
	health := c.sched.Health(c.now())
	res := rpc.PoolStatusResult{Quarantined: health.Quarantined, Paused: map[string]time.Time{}}
	for pool, pause := range health.Paused {
		res.Paused[pool] = pause.Until
	}
	res.Outages = c.outages.Status()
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
		return rpc.PoolShowResult{}, fmt.Errorf("%w: pool %q", domain.ErrNotFound, p.Pool)
	}
	return rpc.PoolShowResult{
		Pool: p.Pool, Agent: pool.Agent, Project: pool.Project, Labels: pool.Labels,
		Sandbox: cfg.ExplainSandbox(p.Pool), Isolation: cfg.ExplainIsolation(p.Pool),
	}, nil
}

// poolList returns scaling and health for pools matching every requested label.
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

// Ready-work wakes (JOB-197). An idle runner used to ask the store for
// work every Options.Poll, so a new ticket waited up to a poll and an
// idle pool cost steady queries. Now a ticket that becomes claimable
// wakes its pool's idle runners; Poll is only the fallback for a wake
// nobody sent (a deferral running out, a provider slot turning ready).
//
// A pool's wake is a channel closed and replaced on each wake, so it
// reaches every runner waiting on it, however many. A runner takes the
// channel before it asks the store for work: a ticket committed after the
// ask closes the channel it holds, so no wake falls between the ask and
// the wait.

// readyOps are the history ops that can make a ticket claimable: a new
// ticket, one handed back (release, handoff, an expired lease), reopened,
// or changed (a wait cleared, a deferral lifted, a pool or holder set),
// or one whose blocker edge went.
var readyOps = []string{"create", "release", "handoff", "lease_expired", "reopen", "update", "edge_remove"}

// noteChange wakes who a committed history row can give work to. t is
// the ticket now, nil if it is gone. It runs in the events pump, which
// reads every committed row once, so a write anywhere wakes the runners
// without its writer knowing about them.
func (c *Controller) noteChange(h store.HistoryEntry, t *domain.Ticket) {
	if t == nil {
		return
	}
	switch t.Kind {
	case domain.KindMessage:
		if h.Op == "create" {
			c.wakeMessage(t)
		}
	case domain.KindSession:
		// Never claimed, and closing one frees no slot.
	default:
		switch {
		case h.Op == "close":
			// Closing a blocker readies its dependents, closing a holder
			// frees its resource slots: either can be in another pool.
			c.sched.WakeAllPools()
		case slices.Contains(readyOps, h.Op) && t.Status == domain.StatusOpen && t.Pool != "":
			c.sched.WakePool(t.Pool)
		}
		// Work pre-assigned to a session is claimed by that session whatever
		// the ticket's pool.
		if t.Holder != "" && t.Status == domain.StatusOpen && c.super != nil {
			if pool, ok := c.super.Pool(t.Holder); ok {
				c.sched.WakePool(pool)
			}
		}
	}
}

// wakeMessage wakes the idle runners a new message is for, so it is
// delivered now and not at the next poll: a pool message wakes the pool,
// one to a session id wakes that session's pool, one to a key (which
// pool holds it is not known here) wakes every pool.
func (c *Controller) wakeMessage(t *domain.Ticket) {
	f, err := domain.DecodeFields[domain.MessageFields](*t)
	if err != nil || f.To == "" {
		return
	}
	if pool, ok := strings.CutPrefix(f.To, "pool:"); ok && pool != "" {
		c.sched.WakePool(pool)
		return
	}
	if c.super != nil {
		if pool, ok := c.super.Pool(f.To); ok {
			c.sched.WakePool(pool)
			return
		}
	}
	c.sched.WakeAllPools()
}

// heldSet is the holders of every in-progress ticket, in one query: a
// session is working when it is in the set, idle when it is not. The
// gauges, the scale plan and the heartbeats read it once per pass instead
// of asking per session (JOB-197).
func (c *Controller) heldSet(ctx context.Context) (map[string]bool, error) {
	ts, err := c.store.List(ctx, store.Filter{Status: domain.StatusInProgress, Limit: store.NoLimit})
	if err != nil {
		return nil, err
	}
	held := make(map[string]bool, len(ts))
	for _, t := range ts {
		if t.Holder != "" {
			held[t.Holder] = true
		}
	}
	return held, nil
}

// recordRunGauges sets jobshop.runs.needs_human per project.
func (c *Controller) recordRunGauges(ctx context.Context, cfg *config.Config) {
	runs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunNeedsHuman, Order: store.OrderNewest})
	if err != nil {
		return
	}
	counts := map[string]int64{}
	for name := range cfg.Projects {
		counts[name] = 0
	}
	for _, r := range runs {
		if r.Status != domain.StatusClosed {
			counts[r.Project]++
		}
	}
	for p, n := range counts {
		c.metrics.RunsNeedsHuman.Record(ctx, n, metric.WithAttributes(telemetry.AttrProject.String(p)))
	}
}
