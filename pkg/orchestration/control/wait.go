package control

import (
	"context"
	"encoding/json"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// liveLinearWait reads through the identity covering the issue's team.
type liveLinearWait struct{ c *Controller }

func (l liveLinearWait) IssueContext(ctx context.Context, key string) (linear.Context, error) {
	var is linear.Context
	err := l.c.linearSvc().DoKey(ctx, key, func(ctx context.Context, cl *linear.Client) error {
		var err error
		is, err = cl.GetContext(ctx, key, false)
		return err
	})
	return is, err
}

// waitOf returns fields.wait of a task or step, nil for none.
func waitOf(t domain.Ticket) *domain.Wait { return domain.WaitOf(t) }

func withWait(t domain.Ticket, w *domain.Wait) (json.RawMessage, error) {
	return workflow.WithWait(t, w)
}

func (c *Controller) writeWait(ctx context.Context, actor string, t domain.Ticket, w *domain.Wait, u store.Update) (domain.Ticket, error) {
	return c.runService().WriteWait(ctx, actor, t, w, u)
}

func (c *Controller) waitAdd(ctx context.Context, sc scope, p rpc.WaitAddParams) (any, error) {
	return c.runService().WaitAdd(ctx, c.runCaller(sc), p)
}

func (c *Controller) waitList(ctx context.Context, sc scope, p rpc.WaitListParams) (any, error) {
	return c.runService().WaitList(ctx, sc.runScope(), p)
}

func (c *Controller) waitClear(ctx context.Context, sc scope, p rpc.WaitClearParams) (any, error) {
	return c.runService().WaitClear(ctx, sc.runScope(), p)
}

func (c *Controller) waiting(ctx context.Context, project string) ([]domain.Ticket, error) {
	return c.runService().Waiting(ctx, project)
}

func (c *Controller) clearWait(ctx context.Context, t domain.Ticket, w *domain.Wait, why string) (domain.Ticket, error) {
	return c.runService().ClearWait(ctx, t, w, why)
}

func (c *Controller) applyWait(ctx context.Context, t domain.Ticket, w *domain.Wait, d workflow.Decision) error {
	return c.liveRuns().ApplyWait(ctx, t, w, d)
}

func (c *Controller) waitHost(src workflow.Source, ths threads.Source) workflow.WaitHost {
	return c.liveRuns().WaitHost(src, liveLinearWait{c}, threads.Replies{E: c.threadEngine(), Src: ths})
}

func (c *Controller) wakeQuestionClosed(t domain.Ticket) {
	c.runService().WakeQuestionClosed(t)
}
