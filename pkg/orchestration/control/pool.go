package control

import (
	"context"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/sandbox"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/poolservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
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

func (c *Controller) preflightSpec(cfg *config.Config, pool string) (host.Spec, bool) {
	return c.poolService().PreflightSpec(cfg, pool)
}

func (c *Controller) preflightPools(ctx context.Context) {
	c.poolService().PreflightPools(ctx)
}

func (c *Controller) preflightFailures(ctx context.Context, cfg *config.Config) map[string]string {
	return c.poolService().PreflightFailures(ctx, cfg)
}

func (c *Controller) poolSandbox(pool, own, exe, cwd, home string) (*sandbox.Sandbox, error) {
	return c.poolService().PoolSandbox(pool, own, exe, cwd, home)
}

func (c *Controller) sandboxKey(pool string) []string {
	return c.poolService().SandboxKey(pool)
}

func (c *Controller) checkSandboxDNS(pool string, s *sandbox.Sandbox) error {
	return c.poolService().CheckSandboxDNS(pool, s)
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
