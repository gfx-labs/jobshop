package control

import (
	"context"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// claimDenyDefer is how long a ticket a claim hook refused stays out of
// the queue, so the session's next claim gets other work.
const claimDenyDefer = 10 * time.Minute

func (c *Controller) guard(ctx context.Context, sc scope, p rpc.GuardParams) (any, error) {
	if p.Action == "" {
		return nil, fmt.Errorf("%w: action is required", domain.ErrInvalid)
	}
	ev := hooks.GuardEvent{Action: p.Action, Target: p.Target, Detail: p.Detail, Session: sc.session, Pool: sc.pool, Project: sc.project, Extra: p.Extra}
	if !sc.admin {
		if t, err := c.currentTicket(ctx, sc, ""); err == nil {
			ev.Ticket = &t
		}
	}
	r, err := c.hooks().Guard(ctx, sc.actor, ev)
	if err != nil {
		return nil, err
	}
	return rpc.GuardResult(r), nil
}

func (c *Controller) askedHuman(ctx context.Context, key string) (rpc.GuardResult, bool) {
	r, ok := c.hooks().AskedHuman(ctx, key)
	return rpc.GuardResult(r), ok
}

// claimHook runs claim hooks for a session claim; any answer but allow
// refuses the claim. ask_human on claim is a deny: there is no ticket to
// wait on before the claim exists.
func (c *Controller) claimHook(ctx context.Context, sc scope, t domain.Ticket) error {
	cfg := c.config()
	if sc.admin || len(cfg.Hooks) == 0 {
		return nil
	}
	a := c.hooks().Run(ctx, cfg, hooks.GuardEvent{On: config.HookClaim, Session: sc.session, Pool: sc.pool, Project: sc.project, Ticket: &t})
	if a.Decision == domain.GuardAllow {
		return nil
	}
	return forbidden("claim hook %s: %s", a.Decision, a.Reason)
}

// pruneSync deletes old guard handler journals.
func (c *Controller) pruneSync(ctx context.Context, _ *config.Config) {
	now := c.now()
	if !c.cleanup.SyncDue(now) {
		return
	}
	n, err := c.hooks().PruneJournals(ctx, now)
	c.logPrune(ctx, "sync journal prune", "sync journal pruned", "invocations", int64(n), err)
}

func (c *Controller) hooks() *hooksvc.Service {
	return c.services.hooks.get(func() *hooksvc.Service { return newHookService(c) })
}

func newHookService(c *Controller) *hooksvc.Service {
	// Remember runs at startup, before the tracker and inbox are ready.
	tickets := hookTickets{c.store, func(ctx context.Context, name string) (int, error) {
		return c.triggerEngine().OpenCount(ctx, name)
	}}
	return hooksvc.New(tickets, hooksvc.Deps{
		Live: c.liveHooks,
		Dir:  c.root.Dir, Log: c.log, Now: c.now, After: c.after,
		Context: func() context.Context { return c.ctx }, Go: c.wg.Go,
		Exe: c.hostExe, Cgroup: c.cgroups.Pool,
		GitHubForRepo: c.githubForRepo, GitHubFor: c.githubFor, LinearFor: c.linearFor,
		Eval: func(ctx context.Context, cfg *config.Config, name string, tr config.Trigger) (triggers.State, error) {
			return c.triggerEngine().Eval(ctx, cfg, name, tr)
		},
		HoldChat: c.holdChat, WakePass: c.wakePass,
		RunMu: &c.runMu, PrepareRun: c.prepareHookRun, WriteRunFields: c.writeRunFields,
		SetRunState: c.setRunState, RecordRunFinding: c.recordRunFinding,
		WakeRun:      func(id string) { c.waits.Subjects(workflow.RunSubject(id)) },
		RemoveRunDir: c.removeRunDir, RunChanged: c.runChanged,
	})
}

// Hook starts use the same intake, title and graph construction as explicit starts.
func (c *Controller) prepareHookRun(ctx context.Context, cfg *config.Config, start hooksvc.Start) (hooks.PreparedRun, error) {
	sc := scope{admin: start.Admin, actor: "automation", project: start.Project}
	p := rpc.RunStartParams{Workflow: start.Workflow, Key: start.Key, Title: start.Title, Inputs: start.Inputs, Vars: start.Vars}
	runs := c.runService()
	plan, err := runs.PrepareRun(ctx, cfg, sc.runScope(), p)
	if err != nil {
		return hooks.PreparedRun{}, err
	}
	return hooks.PreparedRun{Workflow: p.Workflow, Key: p.Key, Build: func(extra map[string]any) (store.Graph, error) {
		return runs.BuildRun(cfg, plan, extra, "")
	}}, nil
}

// Bind store helpers that require the full store behind hooksvc.Tickets.
type hookTickets struct {
	store.Store
	openCount func(context.Context, string) (int, error)
}

func (t hookTickets) Comments(ctx context.Context, id string) ([]domain.Comment, error) {
	return store.Comments(ctx, t.Store, id)
}

func (t hookTickets) OpenRun(ctx context.Context, workflow, key string) (domain.Ticket, error) {
	return store.OpenRun(ctx, t.Store, workflow, key)
}

func (t hookTickets) ReadSetCurrent(ctx context.Context, set map[string]int64) bool {
	return hooks.ReadSetCurrent(ctx, t.Store, set)
}

func (t hookTickets) Plan(ctx context.Context, rt *hooks.Runtime, key string, in hooks.Invocation, runs map[int]hooks.PreparedRun) (store.Graph, error) {
	return (hooks.Planner{Store: t.Store, Runs: runs, OpenCount: t.openCount}).Plan(ctx, rt, key, in)
}

func (t hookTickets) CheckPlan(ctx context.Context, rt *hooks.Runtime, in hooks.Invocation, a *domain.RunAutomation) error {
	return rt.CheckPlan(ctx, t.Store, in, a)
}

func (t hookTickets) CreateApproval(ctx context.Context, nt store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, t.Store, "controller", nt)
}

func (t hookTickets) Comment(ctx context.Context, actor, id, body string) {
	_, _ = store.AddComment(ctx, t.Store, actor, id, body)
}

func (c *Controller) kickHooks() { c.hooks().Kick() }

// liveHooks resolves the current runtime for asynchronous callbacks.
func (c *Controller) liveHooks() *hooks.Runtime { return c.live.Load().runtime }

func (c *Controller) automationList(ctx context.Context, sc scope, p rpc.AutomationListParams) (any, error) {
	if !sc.admin {
		return nil, forbidden("automation audit requires the admin socket")
	}
	return c.hooks().List(ctx, hooks.ListFilter{Run: p.Run, Trigger: p.Trigger, State: p.State, Limit: p.Limit})
}

func (c *Controller) automationShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if !sc.admin {
		return nil, forbidden("automation audit requires the admin socket")
	}
	a, err := c.hooks().Show(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	return rpc.AutomationResult{Invocation: a.Invocation, Attempts: a.Attempts, Calls: a.Calls, Truncated: a.Truncated}, nil
}
