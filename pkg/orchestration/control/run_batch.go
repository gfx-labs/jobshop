package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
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

// batchStart plans all members before locking and commits one graph.
func (c *Controller) batchStart(ctx context.Context, sc scope, p rpc.BatchStartParams) (any, error) {
	// Scope is checked per member by planRun, as for run.start: the
	// planner is a session and starts batches in its own project.
	fields, err := workflow.PlanBatch(p.Key, p.Issues, p.Order)
	if err != nil {
		return nil, err
	}
	issues := fields.Issues
	name := cmp.Or(p.Workflow, defaultBatchWorkflow)
	cfg := c.config()
	issueVar := cmp.Or(cfg.Workflows[name].Issue, "issue")
	plans := make([]workflow.RunPlan, len(issues))
	for i, n := range issues {
		params := rpc.RunStartParams{Workflow: name, Vars: map[string]string{issueVar: n}, Key: "issue-" + n, Project: p.Project}
		start, err := c.prepareRun(ctx, cfg, sc, params)
		if err != nil {
			return nil, fmt.Errorf("issue %s: %w", n, err)
		}
		plans[i] = start
	}
	proj := plans[0].Project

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

	source := workflow.BatchSource{
		Get: c.store.Get, NewID: c.store.NewID,
		OpenRun: func(ctx context.Context, wf, key string) (domain.Ticket, error) {
			return store.OpenRun(ctx, c.store, wf, key)
		},
		Children: func(ctx context.Context, id string) ([]domain.Ticket, error) { return store.Children(ctx, c.store, id) },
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
	out, err := c.store.Apply(ctx, sc.actor, g)
	if err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "batch started", "batch", batchID, "key", p.Key, "issues", issues, "adopted", batch.Adopted)
	res, err := c.batchResult(ctx, out[0])
	if err != nil {
		return nil, err
	}
	res.Adopted = batch.Adopted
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

// batchShow resolves a batch ID or open key and reports blocking edges.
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
	if !sc.sees(b.Project) {
		return nil, sc.notIn(b.Project)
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

// batchList returns open batches in the requested scope.
func (c *Controller) batchList(ctx context.Context, sc scope, p rpc.BatchListParams) (any, error) {
	project, projects, err := sc.listProject(p.Project)
	if err != nil {
		return nil, err
	}
	return c.store.List(ctx, store.Filter{Project: project, Projects: projects, Kind: domain.KindBatch, Status: domain.StatusOpen, Order: store.OrderNewest, Limit: p.Limit})
}

// Run titles (JOB-133). A run of a workflow with an issue or PR var is
// titled with that issue or PR's own title, read when the run starts, so
// Desk and trace say what the work is. The title is cosmetic: dedup keys,
// workflow identity and meta.github / meta.linear (the navigable
// references) do not depend on it, and a failed read falls back to a
// label naming the source instead of stopping the start.

// runTitleTimeout bounds one title read, made off the tick like a check
// (JOB-103).
const runTitleTimeout = 20 * time.Second

// maxRunTitle is the longest run title in runes.
const maxRunTitle = 200

// runSource is the issue or PR a run works on.
type runSource struct {
	kind string // runSourceIssue, runSourcePR or runSourceLinear
	repo string // owner/name; empty for Linear
	ref  string // issue or PR number, or the Linear key
}

const (
	runSourceIssue  = "issue"
	runSourcePR     = "pr"
	runSourceLinear = "linear"
	runSourceAzDO   = "azdo"
)

// runSourceOf is the source of a run of w with vars, if w has one.
func runSourceOf(w config.Workflow, vars map[string]any) (runSource, bool) {
	name, kind := w.Issue, runSourceIssue
	if w.PR != "" {
		name, kind = w.PR, runSourcePR
	}
	if name == "" {
		return runSource{}, false
	}
	ref := strings.TrimSpace(fmt.Sprint(vars[name]))
	if w.Tracker == config.TrackerLinear && kind == runSourceIssue {
		return runSource{kind: runSourceLinear, ref: strings.ToUpper(ref)}, ref != ""
	}
	if w.Tracker == config.TrackerAzDO && kind == runSourceIssue {
		if parsed, ok := domain.ParseIssueRef(config.TrackerAzDO, w.AzDOProject, ref); ok {
			ref = parsed.Key
		}
		ref = strings.TrimPrefix(ref, "#")
		if n, err := strconv.Atoi(ref); err != nil || n <= 0 || strings.TrimSpace(w.AzDOProject) == "" {
			return runSource{}, false
		}
		return runSource{kind: runSourceAzDO, repo: strings.TrimSpace(w.AzDOProject), ref: ref}, true
	}
	ref = strings.TrimPrefix(ref, "#")
	if n, err := strconv.Atoi(ref); err != nil || n <= 0 || w.Repo == "" {
		return runSource{}, false
	}
	return runSource{kind: kind, repo: w.Repo, ref: ref}, true
}

// findingSource is the issue a scan finding is about: an issue_no_run
// finding's subject is a GitHub issue number of the signal's repo, a
// linear_issue_no_run finding's a Linear key. Other signals have none.
func findingSource(tr config.Trigger, s triggers.Finding) (runSource, bool) {
	for _, sig := range tr.When.Scan {
		if sig.Signal != s.Signal {
			continue
		}
		switch s.Signal {
		case config.SignalIssueNoRun:
			if n, err := strconv.Atoi(s.Subject); err == nil && n > 0 && sig.Repo != "" {
				return runSource{kind: runSourceIssue, repo: sig.Repo, ref: s.Subject}, true
			}
		case config.SignalLinearIssueNoRun:
			return runSource{kind: runSourceLinear, ref: strings.ToUpper(s.Subject)}, true
		case config.SignalAzDOIssueNoRun:
			if n, err := strconv.Atoi(strings.TrimPrefix(s.Subject, "#")); err == nil && n > 0 && sig.Project != "" {
				return runSource{kind: runSourceAzDO, repo: sig.Project, ref: strconv.Itoa(n)}, true
			}
		}
	}
	return runSource{}, false
}

// label names the source for a run whose title could not be read.
func (s runSource) label() string {
	switch s.kind {
	case runSourceLinear:
		return "Linear " + s.ref
	case runSourceAzDO:
		return "Azure Boards " + s.repo + "#" + s.ref
	case runSourcePR:
		return "PR " + s.repo + "#" + s.ref
	}
	return "Issue " + s.repo + "#" + s.ref
}

func (s runSource) key() string { return s.kind + "\x00" + s.repo + "\x00" + s.ref }

// sourceTitle is the title of src, or its label when the read fails. A
// start from a pass returns triggers.ErrCheckPending and the replay has the read
// (JOB-103).
func (c *Controller) sourceTitle(ctx context.Context, cfg *config.Config, src runSource) (string, error) {
	res, err := triggers.OffTick(ctx, triggers.Need{
		Key: "runtitle\x00" + src.key(), Poller: "run_title", Timeout: runTitleTimeout,
		Run: func(ctx context.Context) triggers.Result {
			t, err := c.readSourceTitle(c.linearSvc().PollerCtx(ctx), cfg, src)
			return triggers.Result{Out: t, Err: err}
		},
	})
	if err != nil {
		return "", err
	}
	if res.Err != nil {
		c.log.WarnContext(ctx, "run title: read failed, using the source label", "source", src.label(), "err", res.Err)
		return src.label(), nil
	}
	if t := cleanTitle(res.Out); t != "" {
		return t, nil
	}
	return src.label(), nil
}

// readSourceTitle reads the title of src as the identity covering it.
func (c *Controller) readSourceTitle(ctx context.Context, cfg *config.Config, src runSource) (string, error) {
	if src.kind == runSourceLinear {
		cl, err := c.linearClientIn(cfg, src.ref)
		if err != nil {
			return "", err
		}
		return cl.IssueTitle(ctx, src.ref)
	}
	if src.kind == runSourceAzDO {
		cl, project, err := c.azdoForScope(cfg, src.repo)
		if err != nil {
			return "", err
		}
		n, err := strconv.Atoi(src.ref)
		if err != nil || n <= 0 {
			return "", fmt.Errorf("bad Azure DevOps work item id %q", src.ref)
		}
		wi, err := cl.GetWorkItem(ctx, project, n)
		if err != nil {
			return "", err
		}
		return wi.Title, nil
	}
	cl, err := c.githubForRepo(cfg, "", src.repo)
	if err != nil {
		return "", err
	}
	path := "/repos/" + src.repo + "/issues/" + src.ref
	if src.kind == runSourcePR {
		path = "/repos/" + src.repo + "/pulls/" + src.ref
	}
	var v struct {
		Title string `json:"title"`
	}
	if err := cl.Get(ctx, path, &v); err != nil {
		return "", err
	}
	return v.Title, nil
}

// cleanTitle puts s on one line and caps its length.
func cleanTitle(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > maxRunTitle {
		s = string(r[:maxRunTitle-1]) + "…"
	}
	return s
}

// planTitle is the title of the run p starts: p.Title, else its source's.
// "" keeps the default title. A start that will return the open run for
// its key reads nothing.
func (c *Controller) planTitle(ctx context.Context, cfg *config.Config, w config.Workflow, vars map[string]any, p rpc.RunStartParams) (string, error) {
	if t := cleanTitle(p.Title); t != "" {
		return t, nil
	}
	src, ok := runSourceOf(w, vars)
	if !ok {
		return "", nil
	}
	if p.Key != "" {
		if _, err := store.OpenRun(ctx, c.store, p.Workflow, p.Key); err == nil {
			return "", nil
		}
	}
	return c.sourceTitle(ctx, cfg, src)
}

// findingTitle is the title of the run a scan trigger starts for s: its
// issue's own, "" when the finding has no issue (stuck work keeps its
// descriptive default) or the key already has an open run.
func (c *Controller) findingTitle(ctx context.Context, cfg *config.Config, tr config.Trigger, s triggers.Finding, wf, key string) (string, error) {
	src, ok := findingSource(tr, s)
	if !ok {
		return "", nil
	}
	if _, err := store.OpenRun(ctx, c.store, wf, key); err == nil {
		return "", nil
	}
	return c.sourceTitle(ctx, cfg, src)
}
