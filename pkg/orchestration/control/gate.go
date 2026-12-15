package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const gateBaseline = runservice.GateBaseline

func (c *Controller) editGate() *runservice.Gate {
	return &runservice.Gate{Store: runTickets{c.store}, Now: c.now, RestoreEdit: c.restoreEdit}
}

func (c *Controller) editPools(ctx context.Context, ls []domain.Learning) []string {
	return c.editGate().EditPools(ctx, ls)
}

func (c *Controller) recordEdit(ctx context.Context, pr string, ids []int64, mergedAt time.Time) (domain.MemoryEdit, error) {
	return c.editGate().RecordEdit(ctx, pr, ids, mergedAt)
}

func (c *Controller) learnEvaluate(ctx context.Context, _ scope, p rpc.LearnEvaluateParams) (any, error) {
	return c.editGate().Evaluate(ctx, p)
}

func (c *Controller) learnEdits(ctx context.Context, _ scope, p rpc.LearnEditsParams) (any, error) {
	return c.editGate().Edits(ctx, p)
}

func (c *Controller) editsHold(ctx context.Context, w config.EditsWhen, now time.Time) (string, error) {
	return c.editGate().EditsHold(ctx, w, now)
}
