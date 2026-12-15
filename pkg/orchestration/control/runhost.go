package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Bind to the current store and clock. The mutexes, reservations and wait
// queue belong to the controller, not to an individual command or pass.
func (c *Controller) runService() *runservice.Service {
	return &runservice.Service{
		Store: runTickets{c.store}, RunMu: &c.runMu, CommentMu: &c.commentMu,
		Log: c.log, Clock: c.clk(), Wakes: &c.waits.Wakes, Commit: c.opt.Commit,
		Placement: resolvePlacement,
		Intake: func(ctx context.Context, cfg *config.Config, plan workflow.RunPlan) error {
			return c.tickets().IntakeRun(ctx, cfg, plan)
		},
		LinearClient: c.linearClientIn, GitHubForRepo: c.githubForRepo,
		PollerContext:       func(ctx context.Context) context.Context { return c.linearSvc().PollerCtx(ctx) },
		RunWaits:            c.runWaits,
		KickHooks:           c.kickHooks,
		RecordRunFinding:    c.recordRunFinding,
		EscalateFailedSteps: c.escalateFailedSteps,
		EscalateRun:         c.escalateRun, EscalationClosed: c.escalationClosed,
		Unblock:      func(ctx context.Context, q domain.Ticket) { c.linearSvc().Unblock(ctx, q) },
		RemoveRunDir: c.removeRunDir, SweepRunDirs: c.sweepRunDirs,
	}
}

func (c *Controller) liveRuns() *runservice.Live {
	svc := c.hooks()
	return &runservice.Live{
		Service: c.runService(), Config: c.config, RunLinks: c.runLinks, HoldChat: c.holdChat,
		FollowLiveLocked: svc.FollowLiveLocked, RepinRun: svc.RepinRun, ResumeHook: svc.ResumeHook, EscalatePool: c.escalatePool,
	}
}

func (sc scope) runScope() runservice.Scope {
	return runservice.Scope{Admin: sc.admin, Actor: sc.actor, Session: sc.session, Project: sc.project}
}

func (c *Controller) runCaller(sc scope) runservice.Caller {
	return runservice.Caller{
		Scope:          sc.runScope(),
		DefaultProject: func() (string, error) { return c.project(sc, "") },
		Current:        func(ctx context.Context, id string) (string, error) { return c.current(ctx, sc, id) },
		HeldClaim:      func(ctx context.Context, id string) (store.Claim, error) { return c.heldClaim(ctx, sc, id) },
		RedactComment:  func(id string, text *string) { c.redactWrite(sc, "comment on", id, text) },
		ReviewFinding:  func(ctx context.Context, step domain.Ticket) { c.recordReviewFinding(ctx, sc, step) },
	}
}

// Adapt store helpers without giving the run service the full store.
type runTickets struct{ store.Store }

func (s runTickets) Children(ctx context.Context, id string) ([]domain.Ticket, error) {
	return store.Children(ctx, s.Store, id)
}

func (s runTickets) OpenRun(ctx context.Context, workflow, key string) (domain.Ticket, error) {
	return store.OpenRun(ctx, s.Store, workflow, key)
}

func (s runTickets) OpenBatch(ctx context.Context, project, key string) (domain.Ticket, error) {
	return store.OpenBatch(ctx, s.Store, project, key)
}

func (s runTickets) Edges(ctx context.Context, id string) ([]domain.Edge, error) {
	return store.Edges(ctx, s.Store, id)
}

func (s runTickets) Comments(ctx context.Context, id string) ([]domain.Comment, error) {
	return store.Comments(ctx, s.Store, id)
}

func (s runTickets) AddComment(ctx context.Context, author, id, body string) (domain.Comment, error) {
	return store.AddComment(ctx, s.Store, author, id, body)
}
