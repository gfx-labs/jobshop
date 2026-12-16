package runservice

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Batches (#148 design, #169 build). A batch is a kind batch ticket with no
// pool; its member runs are its children. batch.start writes the batch,
// new runs, re-parents of adopted runs and the cross-run edges in one
// transaction, so no step is claimable before its edges exist.

// defaultBatchWorkflow is the workflow each member run starts.
const defaultBatchWorkflow = "pr-work"

// BatchStart plans all members before locking and commits one graph.
func (c *Live) BatchStart(ctx context.Context, sc rpc.Whoami, p rpc.BatchStartParams) (any, error) {
	// Scope is checked per member by PlanRun, as for run.start: the
	// planner is a session and starts batches in its own project.
	fields, err := workflow.PlanBatch(p.Key, p.Issues, p.Order)
	if err != nil {
		return nil, err
	}
	issues := fields.Issues
	name := cmp.Or(p.Workflow, defaultBatchWorkflow)
	cfg := c.Config()
	issueVar := cmp.Or(cfg.Workflows[name].Issue, "issue")
	plans := make([]workflow.RunPlan, len(issues))
	for i, n := range issues {
		params := rpc.RunStartParams{Workflow: name, Vars: map[string]string{issueVar: n}, Key: "issue-" + n, Project: p.Project}
		start, err := c.PrepareRun(ctx, cfg, sc, params)
		if err != nil {
			return nil, fmt.Errorf("issue %s: %w", n, err)
		}
		plans[i] = start
	}
	proj := plans[0].Project

	c.RunMu.Lock()
	defer c.RunMu.Unlock()
	if t, err := store.OpenBatch(ctx, c.Store, proj, p.Key); err == nil {
		res, err := c.batchResult(ctx, t)
		if err != nil {
			return nil, err
		}
		res.Existing = true
		return res, nil
	} else if !errors.Is(err, domain.ErrNotFound) {
		return nil, err
	}

	source := workflow.BatchSource{
		Get: c.Store.Get, NewID: c.Store.NewID,
		OpenRun: func(ctx context.Context, wf, key string) (domain.Ticket, error) {
			return store.OpenRun(ctx, c.Store, wf, key)
		},
		Children: func(ctx context.Context, id string) ([]domain.Ticket, error) { return store.Children(ctx, c.Store, id) },
	}
	batch, err := source.Build(ctx, cfg, fields, plans)
	if err != nil {
		return nil, err
	}
	g := runGraph(batch.Graph)
	batchID := g.Tickets[0].ID
	g.Fields, g.Revisions, g.Children, g.Unclaimed = batch.Fields, batch.Revisions, batch.Children, batch.Unclaimed
	g.Reparent = make(map[string]string, len(batch.Adopted))
	for _, id := range batch.Adopted {
		g.Reparent[id] = batchID
	}
	out, err := c.Store.Apply(ctx, sc.Actor, g)
	if err != nil {
		return nil, err
	}
	c.Log.InfoContext(ctx, "batch started", "batch", batchID, "key", p.Key, "issues", issues, "adopted", batch.Adopted)
	res, err := c.batchResult(ctx, out[0])
	if err != nil {
		return nil, err
	}
	res.Adopted = batch.Adopted
	c.KickHooks()
	return res, nil
}

// batchResult loads the batch's member runs in fields.issues order.
func (c *Service) batchResult(ctx context.Context, b domain.Ticket) (rpc.BatchResult, error) {
	res := rpc.BatchResult{Batch: b, Runs: []rpc.RunResult{}}
	kids, err := store.Children(ctx, c.Store, b.ID)
	if err != nil {
		return res, err
	}
	if err := workflow.OrderMembers(b, kids); err != nil {
		return res, err
	}
	for _, k := range kids {
		if k.Kind != domain.KindRun {
			continue
		}
		r, err := c.RunResult(ctx, k)
		if err != nil {
			return res, err
		}
		res.Runs = append(res.Runs, r)
	}
	return res, nil
}

// reconcileBatch sets the batch fields.state from its member runs, the way
// runs derive theirs from steps (#170): failed if a member run closed
// without done (cancelled), done when every member is done, needs_human if
// any member needs a human, running once any member step was claimed.
// A batch that reaches done or failed is closed with that resolution. It
// files no escalation of its own: needs_human points at the member run.
func (c *Service) reconcileBatch(ctx context.Context, batchID string) {
	c.RunMu.Lock()
	defer c.RunMu.Unlock()
	b, err := c.Store.Get(ctx, batchID)
	if err != nil || b.Kind != domain.KindBatch || b.Status == domain.StatusClosed {
		return
	}
	f, err := domain.DecodeFields[domain.BatchFields](b)
	if err != nil {
		return
	}
	kids, err := store.Children(ctx, c.Store, batchID)
	if err != nil {
		return
	}
	state, err := workflow.BatchState(f.State, kids, func(id string) ([]domain.Ticket, error) { return store.Children(ctx, c.Store, id) })
	if err != nil || state == f.State {
		return
	}
	f.State = state
	raw, err := json.Marshal(f)
	if err != nil {
		return
	}
	if b, err = c.Store.Update(ctx, "controller", b.ID, store.Update{Fields: raw, IfRevision: b.Revision}); err != nil {
		c.Log.ErrorContext(ctx, "batch state", "batch", batchID, "err", err)
		return
	}
	if state == domain.BatchDone || state == domain.BatchFailed {
		if _, err := c.closeTicket(ctx, "controller", b.ID, nil, state); err != nil {
			c.Log.ErrorContext(ctx, "close batch", "batch", batchID, "err", err)
			return
		}
	}
	c.Log.InfoContext(ctx, "batch state", "batch", batchID, "key", f.Key, "state", state)
}

// SweepBatches re-derives every open batch each tick, catching changes
// made by paths that do not call RunChanged.
func (c *Service) SweepBatches(ctx context.Context) {
	bs, err := c.Store.List(ctx, store.Filter{Kind: domain.KindBatch, Status: domain.StatusOpen})
	if err != nil {
		return
	}
	for _, b := range bs {
		c.reconcileBatch(ctx, b.ID)
	}
}

// BatchShow resolves a batch ID or open key and reports blocking edges.
func (c *Service) BatchShow(ctx context.Context, sc Caller, p rpc.IDParams) (any, error) {
	b, err := c.Store.Get(ctx, p.ID)
	if errors.Is(err, domain.ErrNotFound) {
		proj, perr := sc.DefaultProject()
		if perr != nil {
			return nil, err
		}
		b, err = store.OpenBatch(ctx, c.Store, proj, p.ID)
	}
	if err != nil {
		return nil, err
	}
	if b.Kind != domain.KindBatch {
		return nil, fmt.Errorf("%w: %s is a %s, not a batch", domain.ErrInvalid, p.ID, b.Kind)
	}
	if !sc.Admin && b.Project != sc.Project {
		return nil, forbidden("session is scoped to project %s", sc.Project)
	}
	res, err := c.batchResult(ctx, b)
	if err != nil {
		return nil, err
	}
	members := make([]workflow.Member, len(res.Runs))
	for i, r := range res.Runs {
		members[i] = workflow.Member{Run: r.Run, Steps: r.Steps}
	}
	res.BlockedBy, err = workflow.BlockedBy(members, func(id string) ([]domain.Edge, error) { return store.Edges(ctx, c.Store, id) })
	return res, err
}

// BatchList returns open batches in the requested scope.
func (c *Service) BatchList(ctx context.Context, sc rpc.Whoami, p rpc.BatchListParams) ([]domain.Ticket, error) {
	if !sc.Admin {
		p.Project = sc.Project
	}
	return c.Store.List(ctx, store.Filter{Project: p.Project, Kind: domain.KindBatch, Status: domain.StatusOpen, Order: store.OrderNewest, Limit: p.Limit})
}
