package control

import (
	"context"
	"fmt"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/poolservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) loadScale() {
	c.poolService().LoadScale()
}

func (c *Controller) reconcile(ctx context.Context, cfg *config.Config, held map[string]bool) {
	c.poolService().Reconcile(ctx, cfg, held)
}

func (c *Controller) keepWarm(ctx context.Context, pool string) bool {
	return c.poolService().KeepWarm(ctx, pool)
}

func (c *Controller) sessionCordon(ctx context.Context, id string) *domain.Cordon {
	return c.sessions().SessionCordon(ctx, id)
}

func (c *Controller) scaleEvent(ctx context.Context, pool, op, session string, desired int) {
	c.poolService().ScaleEvent(ctx, pool, op, session, desired)
}

func (c *Controller) checkAssign(ctx context.Context, holder string, force bool) error {
	return c.poolService().CheckAssign(ctx, holder, force)
}

func (c *Controller) crashRelease(ctx context.Context, sessionID string) {
	c.poolService().CrashRelease(ctx, sessionID)
}

func (c *Controller) poolCrashed(pool, reason string) {
	c.poolService().PoolCrashed(pool, reason)
}

func (c *Controller) quarantinePool(ctx context.Context, pool, reason string) {
	c.poolService().QuarantinePool(ctx, pool, reason)
}

func (c *Controller) ensurePoolEscalation(ctx context.Context, pool, reason string) {
	c.poolService().EnsurePoolEscalation(ctx, pool, reason)
}

func (c *Controller) providerPass(ctx context.Context, cfg *config.Config) {
	c.poolService().ProviderPass(ctx, cfg)
}

func (c *Controller) slotEnv(ctx context.Context, t domain.Ticket) []string {
	return c.poolService().SlotEnv(ctx, t)
}

func (c *Controller) noteChange(h store.HistoryEntry, t *domain.Ticket) {
	c.poolService().NoteChange(h, t)
}

func (c *Controller) signalResourceWait(ctx context.Context, now time.Time, after time.Duration) ([]triggers.Finding, error) {
	return c.poolService().SignalResourceWait(ctx, now, after)
}

func (c *Controller) resourceAttention(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	return c.poolService().ResourceAttention(ctx, cfg)
}

func (c *Controller) runWaits(ctx context.Context, steps []domain.Ticket) ([]domain.ResourceWait, error) {
	return c.poolService().RunWaits(ctx, steps)
}

func (c *Controller) escalatePool(ctx context.Context, cfg *config.Config, step *domain.Ticket, why string) {
	c.poolService().EscalatePool(ctx, cfg, step, why)
}

func (c *Controller) escalateFailedSteps(ctx context.Context, cfg *config.Config, steps []domain.Ticket) {
	c.poolService().EscalateFailedSteps(ctx, cfg, steps)
}

func (c *Controller) preflightPools(ctx context.Context) {
	c.poolService().PreflightPools(ctx)
}

func (c *Controller) preflightFailures(ctx context.Context, cfg *config.Config) map[string]string {
	return c.poolService().PreflightFailures(ctx, cfg)
}

func (c *Controller) applyIsolation(spec *host.Spec, pool string) error {
	return c.poolService().ApplyIsolation(spec, pool)
}

func (c *Controller) isolationKey(pool string) []string {
	return c.poolService().IsolationKey(pool)
}

func (c *Controller) recordCgroupMetrics(ctx context.Context, cfg *config.Config, pools map[string][]string) {
	c.poolService().RecordCgroupMetrics(ctx, cfg, pools)
}

func resolvePlacement(cfg *config.Config, w *config.Workflow, p *config.Placement, vars map[string]any) (*domain.StepPlacement, error) {
	return poolservice.ResolvePlacement(cfg, w, p, vars)
}

func (c *Controller) placeSteps(ctx context.Context, cfg *config.Config) {
	c.poolService().PlaceSteps(ctx, cfg)
}

func newPoolService(c *Controller) *poolservice.Service {
	sessions := c.sessions()
	return poolservice.New(poolservice.Deps{
		Root: c.root, Config: c.config, Now: c.now, Log: c.log, Metrics: c.metrics, Publish: c.events.Publish,
		Store: poolStore{c.store}, Scheduler: &c.sched, Outages: &c.outages,
		Cgroups: &c.cgroups, DNSChecks: &c.dnsChecks, Preflight: c.opt.Preflight,
		Calls: c.offCalls, StepEvent: c.stepEvent, EscalationChat: c.ensureEscalationChat,
		Sessions: poolservice.Sessions{
			BackingOff: c.super.BackingOffPools, RunnerPool: c.super.Pool,
			HostCounted: sessions.HostCounted, SlotCapacity: sessions.SlotCapacity, ResumeReady: sessions.ResumeReady,
			OpenTicket: c.openSessionTicket, Cordon: sessions.SessionCordon, SetCordon: sessions.SetCordon, Info: c.sessionInfo,
			Scope: c.sessionScope, SandboxInputs: c.sandboxInputs,
			Start: func(ctx context.Context, cfg *config.Config, name, repo string) error {
				p := cfg.Pools[name]
				_, err := sessions.NewSession(ctx, cfg, "controller", p.Project, name, p.Agent, "", "", "", repo)
				return err
			},
			ExitReason: func(id string) (string, bool) {
				if ex, ok := host.ReadExit(c.root.SessionDir(id)); ok {
					return fmt.Sprintf("%s (code %d %s)", ex.Reason, ex.ExitCode, ex.Signal), true
				}
				return "", false
			},
		},
	}, slotHost{c})
}

func (c *Controller) sandboxInputs(t domain.Ticket, f domain.SessionFields) (host.Spec, string, string, error) {
	spec, exe, err := c.hostSpec(t, f)
	if err != nil {
		return host.Spec{}, "", "", err
	}
	home := ""
	if _, _, ok, _ := c.mappedUser(t.Pool, f.Slot); ok {
		home = c.mappedHomeDir(t.Pool, f.Slot)
	}
	return spec.Spec, exe, home, nil
}

// poolStore adapts store helpers without handing the service the whole store.
type poolStore struct{ store.Store }

func (s poolStore) Edges(ctx context.Context, id string) ([]domain.Edge, error) {
	return store.Edges(ctx, s.Store, id)
}

func (s poolStore) History(ctx context.Context, id string) ([]store.HistoryEntry, error) {
	return store.History(ctx, s.Store, id)
}

func (s poolStore) AddLabel(ctx context.Context, id, label string) error {
	return store.AddLabel(ctx, s.Store, "controller", id, label)
}

func (s poolStore) Comment(ctx context.Context, id, body string) {
	_, _ = store.AddComment(ctx, s.Store, "controller", id, body)
}

func (s poolStore) CreateEscalation(ctx context.Context, t store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, s.Store, "controller", t)
}

func (s poolStore) LastActivity(ctx context.Context, t domain.Ticket) (time.Time, error) {
	return triggers.LastActivity(ctx, s.Store, t)
}

func (s poolStore) LastUnblocked(ctx context.Context, t domain.Ticket, last time.Time) (time.Time, error) {
	return triggers.LastUnblocked(ctx, s.Store, t, last)
}

// slotHost is the controller as slotprovider.Host.
type slotHost struct{ c *Controller }

func (h slotHost) Now() time.Time           { return h.c.now() }
func (h slotHost) Go(f func())              { h.c.wg.Go(f) }
func (h slotHost) Context() context.Context { return h.c.ctx }
func (h slotHost) Dir() string              { return h.c.root.Dir }
func (h slotHost) Env() []string            { return session.InheritedEnv() }

func (h slotHost) Resources(ctx context.Context, pool string) (domain.ResourceReport, error) {
	return h.c.store.Resources(ctx, pool)
}

func (c *Controller) sessionScope(id string) string {
	iso, ok, err := host.ReadIsolation(c.root.SessionDir(id))
	if !ok || err != nil || iso.Cgroup == nil {
		return ""
	}
	return iso.Cgroup.Dir
}

func (c *Controller) poolScaleRPC(ctx context.Context, sc scope, p rpc.PoolScaleParams) (any, error) {
	if err := c.requireGrant(sc, "pool-scale", "pool scale"); err != nil {
		return nil, err
	}
	return c.poolService().Scale(ctx, p)
}

func (c *Controller) sessionCordonRPC(ctx context.Context, sc scope, p rpc.SessionCordonParams) (any, error) {
	if err := c.requireGrant(sc, "session-cordon", "session cordon"); err != nil {
		return nil, err
	}
	return c.poolService().Cordon(ctx, sc.actor, p)
}

func (c *Controller) poolUnquarantine(ctx context.Context, sc scope, p rpc.PoolParams) (any, error) {
	if err := c.requireGrant(sc, "pool-unquarantine", "pool unquarantine"); err != nil {
		return nil, err
	}
	return c.poolService().Unquarantine(ctx, p)
}

func (c *Controller) poolShow(_ context.Context, sc scope, p rpc.PoolShowParams) (any, error) {
	if err := c.requireGrant(sc, "pool-list", "pool show"); err != nil {
		return nil, err
	}
	return c.poolService().Show(p)
}

func (c *Controller) poolList(ctx context.Context, sc scope, p rpc.PoolListParams) (any, error) {
	if err := c.requireGrant(sc, "pool-list", "pool list"); err != nil {
		return nil, err
	}
	return c.poolService().List(ctx, p), nil
}

func (c *Controller) resourceAdd(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceAdd, "resource add"); err != nil {
		return nil, err
	}
	return c.poolService().AddSlot(ctx, sc.actor, p)
}

func (c *Controller) resourceRemove(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceRemove, "resource remove"); err != nil {
		return nil, err
	}
	return c.poolService().RemoveSlot(ctx, sc.actor, p)
}

func (c *Controller) resourceUnhealthy(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceUnhealthy, "resource unhealthy"); err != nil {
		return nil, err
	}
	return c.poolService().Unhealthy(ctx, sc.actor, p)
}

func (c *Controller) resourceList(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceList, "resource list"); err != nil {
		return nil, err
	}
	return c.poolService().Resources(ctx)
}

func (c *Controller) drainPools(ctx context.Context, sc scope, p rpc.DrainParams) (any, error) {
	if err := c.requireGrant(sc, "drain", "drain"); err != nil {
		return nil, err
	}
	return c.poolService().Drain(ctx, p)
}

func (c *Controller) sessionSandbox(ctx context.Context, sc scope, p rpc.SessionSandboxParams) (any, error) {
	if err := requireAdmin(sc, "session sandbox"); err != nil {
		return nil, err
	}
	return c.poolService().SessionSandbox(ctx, p)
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
