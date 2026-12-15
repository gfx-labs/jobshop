package poolservice

import (
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// EscalatePool moves a step to its retry_pool (JOB-59) when it has one
// and is not on it yet. The move is one way: nothing moves a step back,
// so a run never routes down after a failure. A held step is left alone
// (its holder may still be working); the next event after it reopens
// moves it.
func (c *Service) EscalatePool(ctx context.Context, cfg *config.Config, step *domain.Ticket, why string) {
	if step.Kind != domain.KindStep || step.Status == domain.StatusInProgress {
		return
	}
	sf, err := domain.DecodeFields[domain.StepFields](*step)
	if err != nil || sf.RetryPool == "" || step.Pool == sf.RetryPool {
		return
	}
	if _, ok := cfg.Pools[sf.RetryPool]; !ok {
		c.d.Log.WarnContext(ctx, "retry pool not configured", "step", step.ID, "pool", sf.RetryPool)
		return
	}
	from, to := step.Pool, sf.RetryPool
	t, err := c.d.Store.Update(ctx, "controller", step.ID, store.Update{
		Pool:       &to,
		IfRevision: step.Revision,
		Comment:    fmt.Sprintf("Moved from %s to retry pool %s (%s).", from, to, why),
	})
	if err != nil {
		c.d.Log.WarnContext(ctx, "retry pool move", "step", step.ID, "err", err)
		return
	}
	*step = t
	c.d.Log.InfoContext(ctx, "step moved to retry pool", "step", step.ID, "from", from, "to", to)
}

// EscalateFailedSteps moves each open step of a run that has failed an
// attempt to its retry pool. Called on every run event, so a failed
// close, a release and an expired lease all land here.
func (c *Service) EscalateFailedSteps(ctx context.Context, cfg *config.Config, steps []domain.Ticket) {
	for i := range steps {
		if attempt := workflow.RetryAttempt(steps[i]); attempt > 0 {
			c.EscalatePool(ctx, cfg, &steps[i], fmt.Sprintf("attempt %d failed", attempt))
		}
	}
}
