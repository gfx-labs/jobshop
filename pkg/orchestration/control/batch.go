package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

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

// parseOrder turns "a>b>c" chains into [a b] [b c] pairs. Every issue named
// must be in issues.
func parseOrder(order, issues []string) ([][2]string, error) {
	var pairs [][2]string
	for _, chain := range order {
		parts := strings.Split(chain, ">")
		if len(parts) < 2 {
			return nil, fmt.Errorf("%w: order %q: want a>b", domain.ErrInvalid, chain)
		}
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
			if !slices.Contains(issues, parts[i]) {
				return nil, fmt.Errorf("%w: order %q: issue %q is not in the batch", domain.ErrInvalid, chain, parts[i])
			}
		}
		for i := 1; i < len(parts); i++ {
			if parts[i-1] == parts[i] {
				return nil, fmt.Errorf("%w: order %q: issue %s after itself", domain.ErrInvalid, chain, parts[i])
			}
			p := [2]string{parts[i-1], parts[i]}
			if !slices.Contains(pairs, p) {
				pairs = append(pairs, p)
			}
		}
	}
	return pairs, nil
}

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
	if p.Key == "" {
		return nil, fmt.Errorf("%w: batch: key is required", domain.ErrInvalid)
	}
	if len(p.Issues) == 0 {
		return nil, fmt.Errorf("%w: batch: issues are required", domain.ErrInvalid)
	}
	issues := make([]string, len(p.Issues))
	for i, n := range p.Issues {
		n = strings.TrimPrefix(strings.TrimSpace(n), "#")
		if n == "" || slices.Contains(issues[:i], n) {
			return nil, fmt.Errorf("%w: batch: empty or repeated issue %q", domain.ErrInvalid, p.Issues[i])
		}
		issues[i] = n
	}
	pairs, err := parseOrder(p.Order, issues)
	if err != nil {
		return nil, err
	}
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
	proj := plans[0].plan.proj
	dynamic := plans[0].plan.w.OnStart != ""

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
	bf, err := json.Marshal(domain.BatchFields{Key: p.Key, Issues: issues, Order: pairs, State: domain.BatchOpen})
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
	for _, pr := range pairs {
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
	f, err := domain.DecodeFields[domain.BatchFields](b)
	if err != nil {
		return res, err
	}
	rank := func(t domain.Ticket) int {
		if rf, err := domain.DecodeFields[domain.RunFields](t); err == nil {
			if i := slices.Index(f.Issues, strings.TrimPrefix(rf.Key, "issue-")); i >= 0 {
				return i
			}
		}
		return len(f.Issues)
	}
	slices.SortStableFunc(kids, func(x, y domain.Ticket) int { return rank(x) - rank(y) })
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

// deriveBatch sets the batch fields.state from its member runs, the way
// runs derive theirs from steps (#170): failed if a member run closed
// without done (cancelled), done when every member is done, needs_human if
// any member needs a human, running once any member step was claimed.
// A batch that reaches done or failed is closed with that resolution. It
// files no escalation of its own: needs_human points at the member run.
func (c *Controller) deriveBatch(ctx context.Context, batchID string) {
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
	state, err := c.batchState(ctx, f.State, kids)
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

// batchProgress folds member runs in order so we stop reading steps once activity is known.
type batchProgress struct {
	members, done       int
	started, needsHuman bool
}

func (b batchProgress) decision(cur string) string {
	switch {
	case b.members == 0:
		return cur
	case b.done == b.members:
		return domain.BatchDone
	case b.needsHuman:
		return domain.BatchNeedsHuman
	case b.started:
		return domain.BatchRunning
	default:
		return domain.BatchOpen
	}
}

func (c *Controller) batchState(ctx context.Context, cur string, kids []domain.Ticket) (string, error) {
	progress := batchProgress{started: cur != domain.BatchOpen}
	for _, k := range kids {
		if k.Kind != domain.KindRun {
			continue
		}
		rf, err := domain.DecodeFields[domain.RunFields](k)
		if err != nil {
			return "", err
		}
		progress.members++
		if k.Status == domain.StatusClosed {
			if rf.State != domain.RunDone {
				return domain.BatchFailed, nil
			}
			progress.done++
			progress.started = true
		} else if rf.State == domain.RunNeedsHuman {
			progress.needsHuman = true
		}
		if !progress.started {
			steps, err := store.Children(ctx, c.store, k.ID)
			if err != nil {
				return "", err
			}
			progress.started = slices.ContainsFunc(steps, func(s domain.Ticket) bool { return s.Status != domain.StatusOpen || s.Holder != "" })
		}
	}
	return progress.decision(cur), nil
}

// runBatchEvent derives the state of the batch a run belongs to, if any.
func (c *Controller) runBatchEvent(ctx context.Context, runID string) {
	if run, err := c.store.Get(ctx, runID); err == nil {
		c.runBatchOf(ctx, run)
	}
}

// runBatchOf is runBatchEvent for a run already read.
func (c *Controller) runBatchOf(ctx context.Context, run domain.Ticket) {
	if run.ParentID != "" {
		c.deriveBatch(ctx, run.ParentID)
	}
}

// sweepBatches re-derives every open batch each tick, catching changes
// made by paths that do not call runBatchEvent.
func (c *Controller) sweepBatches(ctx context.Context) {
	bs, err := c.store.List(ctx, store.Filter{Kind: domain.KindBatch, Status: domain.StatusOpen})
	if err != nil {
		return
	}
	for _, b := range bs {
		c.deriveBatch(ctx, b.ID)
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
	return res, c.batchBlocked(ctx, &res)
}

// batchBlocked fills BlockedBy: for each member run, the issues of other
// members whose open steps block the run's current step.
func (c *Controller) batchBlocked(ctx context.Context, res *rpc.BatchResult) error {
	issueOf := map[string]string{} // open step id -> issue
	for _, r := range res.Runs {
		rf, err := domain.DecodeFields[domain.RunFields](r.Run)
		if err != nil {
			return err
		}
		for _, s := range r.Steps {
			if s.Status != domain.StatusClosed {
				issueOf[s.ID] = strings.TrimPrefix(rf.Key, "issue-")
			}
		}
	}
	res.BlockedBy = map[string][]string{}
	for _, r := range res.Runs {
		cur := currentStep(r.Steps)
		if cur == nil || r.Run.Status == domain.StatusClosed {
			continue
		}
		edges, err := store.Edges(ctx, c.store, cur.ID)
		if err != nil {
			return err
		}
		for _, e := range edges {
			if e.From != cur.ID || !e.Kind.Blocking() {
				continue
			}
			if n, ok := issueOf[e.To]; ok && !slices.Contains(res.BlockedBy[r.Run.ID], n) {
				res.BlockedBy[r.Run.ID] = append(res.BlockedBy[r.Run.ID], n)
			}
		}
	}
	return nil
}

// currentStep is the first step not closed done or skipped, or nil.
func currentStep(steps []domain.Ticket) *domain.Ticket {
	for i := range steps {
		if !domain.StepFinished(steps[i]) {
			return &steps[i]
		}
	}
	return nil
}

func (c *Controller) batchList(ctx context.Context, sc scope, p rpc.BatchListParams) (any, error) {
	if !sc.admin {
		p.Project = sc.project
	}
	return c.store.List(ctx, store.Filter{Project: p.Project, Kind: domain.KindBatch, Status: domain.StatusOpen, Order: store.OrderNewest, Limit: p.Limit})
}
