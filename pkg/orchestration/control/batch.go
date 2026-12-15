package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Batches (#148 design, #169 build). A batch is a kind batch ticket with no
// pool; its member runs are its children. batch.start writes the batch,
// new runs, re-parents of adopted runs and the cross-run edges in one
// transaction, so no step is claimable before its edges exist.

// defaultBatchWorkflow is the workflow each member run starts.
const defaultBatchWorkflow = "pr-work"

// batchMember is one issue's run while a start is being planned.
type batchMember struct {
	id, first, last string
	adopted         *domain.Ticket
	steps           []domain.Ticket // adopted steps
	index           int             // new run's position in the batch graph
}

func (c *Controller) batchStart(ctx context.Context, sc scope, p rpc.BatchStartParams) (any, error) {
	// Scope is checked per member by planRun, as for run.start: the
	// planner is a session and starts batches in its own project.
	fields, err := workflow.PlanBatch(p.Key, p.Issues, p.Order)
	if err != nil {
		return nil, err
	}
	issues := fields.Issues
	workflow := cmp.Or(p.Workflow, defaultBatchWorkflow)
	cfg := c.config()
	issueVar := cmp.Or(cfg.Workflows[workflow].Issue, "issue")
	plans := make([]preparedRun, len(issues))
	for i, n := range issues {
		params := rpc.RunStartParams{Workflow: workflow, Vars: map[string]string{issueVar: n}, Key: "issue-" + n, Project: p.Project}
		if plans[i], err = c.prepareRun(ctx, cfg, sc, params); err != nil {
			return nil, fmt.Errorf("issue %s: %w", n, err)
		}
	}
	proj := plans[0].plan.Project
	dynamic := plans[0].plan.Workflow.OnStart != ""

	c.runMu.Lock()
	defer c.runMu.Unlock()
	if t, err := store.OpenBatch(ctx, c.store, proj, p.Key); err == nil {
		res, err := c.batchResult(ctx, t)
		if err != nil {
			return nil, err
		}
		res.Existing = true
		return res, nil
	} else if !errors.Is(err, domain.ErrNotFound) {
		return nil, err
	}

	batchID, err := c.store.NewID(proj)
	if err != nil {
		return nil, err
	}
	bf, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	g := store.Graph{
		Fields: map[string]json.RawMessage{}, Revisions: map[string]int64{}, Children: map[string]int64{},
		Tickets:  []store.NewTicket{{ID: batchID, Project: proj, Kind: domain.KindBatch, Title: "Batch " + p.Key, Fields: bf}},
		Reparent: map[string]string{},
	}
	members := map[string]*batchMember{}
	var adopted []string
	for i, n := range issues {
		m := &batchMember{}
		members[n] = m
		start := plans[i]
		run, err := store.OpenRun(ctx, c.store, workflow, start.params.Key)
		switch {
		case err == nil:
			if run.ParentID != "" && run.ParentID != batchID {
				if parent, err := c.store.Get(ctx, run.ParentID); err == nil && parent.Kind == domain.KindBatch && parent.Status != domain.StatusClosed {
					return nil, fmt.Errorf("%w: issue %s: run %s is already in batch %s", domain.ErrInvalid, n, run.ID, parent.ID)
				}
			}
			steps, err := store.Children(ctx, c.store, run.ID)
			if err != nil {
				return nil, err
			}
			if len(steps) == 0 && !dynamic {
				return nil, fmt.Errorf("%w: issue %s: run %s has no steps", domain.ErrInvalid, n, run.ID)
			}
			m.id, m.steps, m.adopted = run.ID, steps, &run
			if !dynamic {
				m.first, m.last = steps[0].ID, steps[len(steps)-1].ID
			}
			g.Reparent[run.ID] = batchID
			adopted = append(adopted, run.ID)
		case errors.Is(err, domain.ErrNotFound):
			graph, err := c.buildRun(cfg, start.plan, start.params, nil, batchID)
			if err != nil {
				return nil, fmt.Errorf("issue %s: %w", n, err)
			}
			m.id, m.index = graph.Tickets[0].ID, len(g.Tickets)
			if !dynamic {
				m.first, m.last = graph.Tickets[1].ID, graph.Tickets[len(graph.Tickets)-1].ID
			}
			g.Tickets = append(g.Tickets, graph.Tickets...)
			g.Edges = append(g.Edges, graph.Edges...)
		default:
			return nil, err
		}
	}
	for _, pr := range fields.Order {
		a, b := members[pr[0]], members[pr[1]]
		if dynamic {
			g.Edges = append(g.Edges, domain.Edge{From: b.id, To: a.id, Kind: domain.EdgeBlocks})
			var fields domain.RunFields
			var raw *json.RawMessage
			if b.adopted != nil {
				raw = &b.adopted.Fields
			} else {
				raw = &g.Tickets[b.index].Fields
			}
			if err := json.Unmarshal(*raw, &fields); err != nil {
				return nil, err
			}
			if fields.Automation == nil {
				return nil, fmt.Errorf("%w: cannot order an adopted static run as a hook workflow", domain.ErrInvalid)
			}
			if !slices.Contains(fields.Automation.After, a.id) {
				fields.Automation.After = append(fields.Automation.After, a.id)
			}
			data, err := json.Marshal(fields)
			if err != nil {
				return nil, err
			}
			*raw = data
			if b.adopted != nil {
				g.Fields[b.id] = data
				g.Revisions[b.id] = b.adopted.Revision
				g.Children[b.id] = int64(len(b.steps))
				for _, step := range b.steps {
					f, err := domain.DecodeFields[domain.StepFields](step)
					if err != nil {
						return nil, err
					}
					if len(f.Needs) > 0 {
						continue
					}
					if step.Status != domain.StatusOpen || step.Holder != "" {
						return nil, fmt.Errorf("%w: run %s has already started", domain.ErrNotHolder, b.id)
					}
					g.Unclaimed = append(g.Unclaimed, step.ID)
					g.Edges = append(g.Edges, domain.Edge{From: step.ID, To: a.id, Kind: domain.EdgeBlocks})
				}
			}
			continue
		}
		if b.adopted != nil {
			// An edge on a claimed step does not stop the session working
			// it, so refuse instead of reporting an order that will not hold.
			s := b.steps[0]
			if s.Status != domain.StatusOpen || s.Holder != "" {
				return nil, fmt.Errorf("%w: issue %s must wait for issue %s, but its run %s step %s is already %s (holder %q)",
					domain.ErrNotHolder, pr[1], pr[0], b.id, s.ID, s.Status, s.Holder)
			}
			if !slices.Contains(g.Unclaimed, b.first) {
				g.Unclaimed = append(g.Unclaimed, b.first)
			}
		}
		g.Edges = append(g.Edges, domain.Edge{From: b.first, To: a.last, Kind: domain.EdgeBlocks})
	}
	out, err := c.store.Apply(ctx, sc.actor, g)
	if err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "batch started", "batch", batchID, "key", p.Key, "issues", issues, "adopted", adopted)
	res, err := c.batchResult(ctx, out[0])
	if err != nil {
		return nil, err
	}
	res.Adopted = adopted
	c.kickHooks()
	return res, nil
}

// batchResult loads the batch's member runs in fields.issues order.
func (c *Controller) batchResult(ctx context.Context, b domain.Ticket) (rpc.BatchResult, error) {
	res := rpc.BatchResult{Batch: b, Runs: []rpc.RunResult{}}
	kids, err := store.Children(ctx, c.store, b.ID)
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
		r, err := c.runResult(ctx, k)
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
func (c *Controller) reconcileBatch(ctx context.Context, batchID string) {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	b, err := c.store.Get(ctx, batchID)
	if err != nil || b.Kind != domain.KindBatch || b.Status == domain.StatusClosed {
		return
	}
	f, err := domain.DecodeFields[domain.BatchFields](b)
	if err != nil {
		return
	}
	kids, err := store.Children(ctx, c.store, batchID)
	if err != nil {
		return
	}
	state, err := workflow.BatchState(f.State, kids, func(id string) ([]domain.Ticket, error) { return store.Children(ctx, c.store, id) })
	if err != nil || state == f.State {
		return
	}
	f.State = state
	raw, err := json.Marshal(f)
	if err != nil {
		return
	}
	if b, err = c.store.Update(ctx, "controller", b.ID, store.Update{Fields: raw, IfRevision: b.Revision}); err != nil {
		c.log.ErrorContext(ctx, "batch state", "batch", batchID, "err", err)
		return
	}
	if state == domain.BatchDone || state == domain.BatchFailed {
		if _, err := store.Close(ctx, c.store, "controller", b.ID, nil, state); err != nil {
			c.log.ErrorContext(ctx, "close batch", "batch", batchID, "err", err)
			return
		}
	}
	c.log.InfoContext(ctx, "batch state", "batch", batchID, "key", f.Key, "state", state)
}

// sweepBatches re-derives every open batch each tick, catching changes
// made by paths that do not call runChanged.
func (c *Controller) sweepBatches(ctx context.Context) {
	bs, err := c.store.List(ctx, store.Filter{Kind: domain.KindBatch, Status: domain.StatusOpen})
	if err != nil {
		return
	}
	for _, b := range bs {
		c.reconcileBatch(ctx, b.ID)
	}
}

func (c *Controller) batchShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	b, err := c.store.Get(ctx, p.ID)
	if errors.Is(err, domain.ErrNotFound) {
		proj, perr := c.project(sc, "")
		if perr != nil {
			return nil, err
		}
		b, err = store.OpenBatch(ctx, c.store, proj, p.ID)
	}
	if err != nil {
		return nil, err
	}
	if b.Kind != domain.KindBatch {
		return nil, fmt.Errorf("%w: %s is a %s, not a batch", domain.ErrInvalid, p.ID, b.Kind)
	}
	if !sc.admin && b.Project != sc.project {
		return nil, forbidden("session is scoped to project %s", sc.project)
	}
	res, err := c.batchResult(ctx, b)
	if err != nil {
		return nil, err
	}
	members := make([]workflow.Member, len(res.Runs))
	for i, r := range res.Runs {
		members[i] = workflow.Member{Run: r.Run, Steps: r.Steps}
	}
	res.BlockedBy, err = workflow.BlockedBy(members, func(id string) ([]domain.Edge, error) { return store.Edges(ctx, c.store, id) })
	return res, err
}

func (c *Controller) batchList(ctx context.Context, sc scope, p rpc.BatchListParams) (any, error) {
	return c.batchListData(ctx, sc, p)
}

func (c *Controller) batchListData(ctx context.Context, sc scope, p rpc.BatchListParams) ([]domain.Ticket, error) {
	if !sc.admin {
		p.Project = sc.project
	}
	return c.store.List(ctx, store.Filter{Project: p.Project, Kind: domain.KindBatch, Status: domain.StatusOpen, Order: store.OrderNewest, Limit: p.Limit})
}
