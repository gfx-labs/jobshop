package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/knowledgesvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) knowledge() *knowledgesvc.Service {
	return c.services.knowledge.get(func() *knowledgesvc.Service {
		return &knowledgesvc.Service{
			Store:        c.store,
			Root:         c.root,
			Log:          c.log,
			Config:       c.config,
			Now:          c.now,
			RequireAdmin: func(w rpc.Whoami, what string) error { return requireAdmin(conversationScope(w), what) },
			RequireGrant: func(w rpc.Whoami, method, what string) error {
				return c.requireGrant(conversationScope(w), method, what)
			},
			Current: scopedCall(c.current),
			RedactWrite: func(w rpc.Whoami, what, target string, texts ...*string) {
				c.redactWrite(conversationScope(w), what, target, texts...)
			},
			EditPools:    c.editPools,
			RecordEdit:   c.recordEdit,
			GitHubOrHost: c.githubOrHost,
			LearningsDue: c.cleanup.LearningsDue,
			GateBaseline: runservice.GateBaseline,
		}
	})
}

func (c *Controller) learningRecorder() knowledgesvc.Recorder {
	return knowledgesvc.Recorder{Store: c.store, Log: c.log}
}

func (c *Controller) learnAdd(ctx context.Context, sc scope, p rpc.LearnParams) (any, error) {
	return c.knowledge().Add(ctx, sc.identity(), p)
}

func (c *Controller) learnList(ctx context.Context, _ scope, p rpc.LearnListParams) (any, error) {
	return c.knowledge().List(ctx, p)
}

func (c *Controller) learnUpdate(ctx context.Context, _ scope, p rpc.LearnUpdateParams) (any, error) {
	return c.knowledge().Update(ctx, p)
}

func (c *Controller) learnExpire(ctx context.Context, sc scope, p rpc.LearnExpireParams) (any, error) {
	return c.knowledge().Expire(ctx, sc.identity(), p)
}

func (c *Controller) record(ctx context.Context, kind string, t domain.Ticket, summary, fix string) {
	c.learningRecorder().Record(ctx, kind, t, summary, fix)
}

func (c *Controller) recordStepFailure(ctx context.Context, t domain.Ticket, how, reason string) {
	c.learningRecorder().RecordStepFailure(ctx, t, how, reason)
}

func failedReason(t domain.Ticket) string {
	if rm, ok := reportOf(t); ok && (rm.State == rpc.ReportFailed || rm.State == rpc.ReportDropped) {
		return rm.Note
	}
	return ""
}

func (c *Controller) recordReviewFinding(ctx context.Context, sc scope, step domain.Ticket) {
	c.knowledge().RecordReviewFinding(ctx, sc.identity(), step)
}

func (c *Controller) recordAnswer(ctx context.Context, qt domain.Ticket, about, from, text string) {
	c.learningRecorder().RecordAnswer(ctx, qt, about, from, text)
}

func (c *Controller) recordRunFinding(ctx context.Context, run domain.Ticket, f domain.RunFields) {
	c.learningRecorder().RecordRunFinding(ctx, run, f, failedReason)
}

func (c *Controller) memoryWrite(ctx context.Context, sc scope, p rpc.MemoryWriteParams) (any, error) {
	return c.knowledge().MemoryWrite(ctx, sc.identity(), p)
}

func (c *Controller) memoryShow(_ context.Context, _ scope, p rpc.MemoryShowParams) (any, error) {
	return c.knowledge().MemoryShow(p)
}

func (c *Controller) restoreEdit(ctx context.Context, e domain.MemoryEdit) error {
	return c.knowledge().RestoreEdit(ctx, e)
}

func (c *Controller) expireLearnings(ctx context.Context, cfg *config.Config) {
	c.knowledge().ExpireDue(ctx, cfg)
}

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
	return (&runservice.Gate{Store: runTickets{c.store}, Now: c.now}).EditsHold(ctx, w, now)
}
