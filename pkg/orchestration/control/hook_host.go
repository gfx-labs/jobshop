package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// hookHost adapts the controller as hooks.Host for durable callbacks.
type hookHost struct{ c *Controller }

// CurrentHooks returns the programs and configuration from the same reload.
func (h hookHost) CurrentHooks() *hooks.Runtime { return h.c.liveHooks() }

// AdmitHook rechecks a queued invocation before the engine runs any code.
func (h hookHost) AdmitHook(ctx context.Context, runtime *hooks.Runtime, in hooks.Invocation) (string, error) {
	c := h.c
	if !hooks.ReadSetCurrent(ctx, c.store, in.ReadSet) {
		return "superseded", nil
	}
	if in.Trigger == "" {
		run, fields, err := c.loadRun(ctx, in.Run)
		if err != nil {
			return "", err
		}
		// A reload since the invocation was queued: move the run to the
		// live callbacks first. That changes the run, so this invocation
		// is superseded and the next drain queues it again.
		moved, _, err := c.followLive(ctx, run, fields)
		if err != nil {
			return "", err
		}
		if moved.Revision != run.Revision {
			return "superseded", nil
		}
		// Before evaluation, so a run2 run without its scope runs no code.
		return "", hooks.CheckRunScope(fields.Automation)
	}
	tr, ok := runtime.Config.Triggers[in.Trigger]
	if !ok {
		return "superseded", nil
	}
	if in.Event != nil && in.Event.Source == "timer" {
		// The timer slot was accepted before the durable invocation existed.
		tr.When.Cron, tr.Cooldown = "", ""
	}
	if len(tr.When.Scan) > 0 {
		// evalScan admitted the finding; max_open is checked again on commit.
		return "", nil
	}
	st, err := c.triggerEngine().Eval(ctx, runtime.Config, in.Trigger, tr)
	if err != nil {
		return "", err
	}
	if !st.Holds {
		return "held", nil
	}
	return "", nil
}

// prepareHookRuns resolves intake and titles before taking runMu. The
// controller chooses the scope and prepares child runs exactly as for an
// explicit run start.
func (h hookHost) prepareHookRuns(ctx context.Context, cfg *config.Config, in hooks.Invocation) (map[int]hooks.PreparedRun, error) {
	c := h.c
	plans := map[int]hooks.PreparedRun{}
	var auto *domain.RunAutomation
	var parentRequester string
	if in.Trigger == "" {
		run, fields, err := c.loadRun(ctx, in.Run)
		if err != nil {
			return nil, err
		}
		auto = fields.Automation
		parentRequester = domain.RequesterOf(run.Meta)
	}
	for i, action := range in.Actions {
		if action.Kind != "start_run" {
			continue
		}
		wf, vars, err := hooks.ResolveStart(cfg, in, auto, action)
		if err != nil {
			return nil, err
		}
		sc := scope{admin: in.Run == "", actor: "automation"}
		if in.RunInput != nil {
			sc.project = in.RunInput.Project
		}
		p := rpc.RunStartParams{Workflow: wf, Key: action.Key, Title: action.Title, Inputs: action.Inputs, Vars: vars, RequestedBy: parentRequester}
		plan, err := c.prepareRun(ctx, cfg, sc, p)
		if err != nil {
			return nil, err
		}
		plans[i] = hooks.PreparedRun{Workflow: p.Workflow, Key: p.Key, Build: func(extra map[string]any) (store.Graph, error) {
			return c.buildRun(cfg, plan, extra, "")
		}}
	}
	return plans, nil
}

// CommitHook holds the run lock from the final configuration check through
// planning, journaling and applying the graph.
func (h hookHost) CommitHook(ctx context.Context, runtime *hooks.Runtime, key string, in hooks.Invocation, journal hooks.JournalPlan) (hooks.Invocation, error) {
	c := h.c
	if !hooks.ReadSetCurrent(ctx, c.store, in.ReadSet) {
		return in, domain.ErrConflict
	}
	if c.liveHooks() != runtime {
		return in, fmt.Errorf("%w: hook configuration changed", domain.ErrConflict)
	}
	plans, err := h.prepareHookRuns(ctx, runtime.Config, in)
	if err != nil {
		return in, err
	}
	c.runMu.Lock()
	defer c.runMu.Unlock()
	if c.liveHooks() != runtime {
		return in, fmt.Errorf("%w: hook configuration changed", domain.ErrConflict)
	}
	graph, err := (hooks.Planner{Store: c.store, Runs: plans, OpenCount: c.triggerEngine().OpenCount}).Plan(ctx, runtime, key, in)
	if err != nil {
		return in, err
	}
	in.Plan = &graph
	for _, ticket := range graph.Tickets {
		in.Targets = append(in.Targets, ticket.ID)
	}
	for _, plan := range plans {
		if existing, err := store.OpenRun(ctx, c.store, plan.Workflow, plan.Key); err == nil && !slices.Contains(in.Targets, existing.ID) {
			in.Targets = append(in.Targets, existing.ID)
		}
	}
	if err := journal(in); err != nil {
		return in, err
	}
	return in, h.applyPlannedHook(ctx, key, in)
}

// ApplyHookPlan replays a journaled graph without rerunning its handler.
func (h hookHost) ApplyHookPlan(ctx context.Context, key string, in hooks.Invocation) error {
	h.c.runMu.Lock()
	defer h.c.runMu.Unlock()
	return h.applyPlannedHook(ctx, key, in)
}

// HookFailed stops a running workflow or records the failure on its ticket.
func (h hookHost) HookFailed(ctx context.Context, key string, in hooks.Invocation) {
	c := h.c
	if in.Run == "" {
		return
	}
	comment := "Automation invocation " + key + " failed: " + in.Error
	c.runMu.Lock()
	stopped := h.stopFailedRun(ctx, in.Run, in.Error, comment)
	c.runMu.Unlock()
	if !stopped {
		_, _ = store.AddComment(ctx, c.store, "controller", in.Run, comment)
	}
}

// stopFailedRun moves a running run to needs_human and records why in one
// write, so whoever sees the state also sees the reason. It starts a new
// escalation round named for the hook error, so a failure after a resume
// files a fresh escalation (#1246). The caller holds runMu. It reports
// whether the comment was written.
func (h hookHost) stopFailedRun(ctx context.Context, id, hookErr, comment string) bool {
	c := h.c
	t, f, err := c.loadRun(ctx, id)
	if err != nil || t.Status == domain.StatusClosed || f.State != domain.RunRunning {
		return false
	}
	f.State = domain.RunNeedsHuman
	f.Escalations++
	f.HookError = cmp.Or(hookErr, "unknown error")
	nt, err := c.writeRunFields(ctx, "controller", t, f, comment)
	if err != nil {
		return false
	}
	c.recordRunFinding(ctx, nt, f)
	// A run wait reads the state: wake the waits on this run (#679).
	c.waits.Subjects(workflow.RunSubject(t.ID))
	return true
}

// HookApplied notifies the scheduler and waiters after a successful commit.
func (h hookHost) HookApplied(ctx context.Context, in hooks.Invocation) {
	c := h.c
	// New tickets are the only readiness change a callback makes (edges
	// only join new steps to existing ones). Command and http steps start
	// and sessions are sized in the pass, so ask for one now instead of
	// leaving the new step to the ticker (JOB-193). An invocation that
	// created nothing asks for nothing: a run with nothing due applies no
	// invocation, so a pass cannot cause the next one.
	if in.Plan != nil && len(in.Plan.Tickets) > 0 {
		c.wakePass()
	}
	if in.Run == "" {
		return
	}
	c.waits.Subjects(workflow.RunSubject(in.Run))
	if run, err := c.store.Get(ctx, in.Run); err == nil && run.Status == domain.StatusClosed {
		c.removeRunDir(run.ID)
	}
	c.runChanged(ctx, in.Run)
}

// GitHubClient serves the github built-in: the shared client of the GitHub
// identity covering repo. An empty repo takes the first github-token
// identity, since an App token needs an owner. There is no fallback to the
// gh CLI.
func (h hookHost) GitHubClient(_ context.Context, repo string) (*github.Client, error) {
	c := h.c
	cfg := c.liveHooks().Config
	if repo != "" {
		return c.githubForRepo(cfg, "", repo)
	}
	for _, n := range cfg.IdentityNames() {
		if id := cfg.Identities[n]; id.Kind == config.IdentityGitHubToken {
			return c.githubFor(n, id, ""), nil
		}
	}
	return nil, errors.New("no github-token identity answers a call without repo; pass repo=")
}

// LinearClient serves the linear built-in: the shared client of the Linear
// identity covering team. An empty team takes the only Linear identity.
func (h hookHost) LinearClient(_ context.Context, team string) (*linear.Client, error) {
	c := h.c
	cfg := c.liveHooks().Config
	var names []string
	for _, n := range cfg.IdentityNames() {
		id := cfg.Identities[n]
		if config.IsLinear(id.Kind) && (team == "" || id.CoversTeam(team)) {
			names = append(names, n)
		}
	}
	switch {
	case len(names) == 0 && team == "":
		return nil, errors.New("no Linear identity configured")
	case len(names) == 0:
		return nil, fmt.Errorf("no Linear identity covers team %s", team)
	case team == "" && len(names) > 1:
		return nil, fmt.Errorf("%d Linear identities; pass team=", len(names))
	}
	return c.linearFor(cfg, names[0]), nil
}

// ResolveAuth resolves a configured identity name into an origin-locked HTTP
// credential for Starlark http.get / http.post / http.request calls that pass
// auth=<name> when no static automation credential matches.
func (h hookHost) ResolveAuth(ctx context.Context, name string) (automation.Credential, error) {
	c := h.c
	cfg := c.liveHooks().Config
	id, ok := cfg.Identities[name]
	if !ok {
		return automation.Credential{}, errors.New("unknown HTTP credential handle")
	}
	if c.minter == nil {
		return automation.Credential{}, errors.New("identity minter is unavailable")
	}
	var (
		orig string
		err  error
	)
	switch id.Kind {
	case config.IdentityToken:
		orig, err = apiOrigin(id.APIURL, "")
	case config.IdentityLinear, config.IdentityLinearApp:
		orig, err = apiOrigin(cmp.Or(id.APIURL, c.linearURL), "https://api.linear.app")
	case config.IdentityGitHubToken:
		orig, err = apiOrigin(id.APIURL, "https://api.github.com")
	default:
		return automation.Credential{}, fmt.Errorf("identity %q (kind %s) cannot be used with http auth=", name, id.Kind)
	}
	if err != nil {
		return automation.Credential{}, err
	}
	tok, err := c.minter.Token(ctx, name, id, "")
	if err != nil {
		return automation.Credential{}, err
	}
	if tok.Token == "" {
		return automation.Credential{}, fmt.Errorf("identity %s: empty token", name)
	}
	headerName, headerValue := "Authorization", "Bearer "+tok.Token
	switch id.Kind {
	case config.IdentityToken:
		headerName = id.TokenAuthHeader()
		headerValue = id.TokenAuthValue(tok.Token)
	case config.IdentityLinear, config.IdentityLinearApp:
		if strings.HasPrefix(tok.Token, "lin_api_") || strings.HasPrefix(tok.Token, "Bearer ") {
			headerValue = tok.Token
		}
	}
	return automation.Credential{
		Origins: []string{orig},
		Headers: map[string]string{headerName: headerValue},
		Secrets: []string{tok.Token},
	}, nil
}

func apiOrigin(rawURL, defaultOrigin string) (string, error) {
	if strings.TrimSpace(rawURL) == "" {
		if defaultOrigin == "" {
			return "", errors.New("identity has no api_url")
		}
		return defaultOrigin, nil
	}
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		return "", fmt.Errorf("invalid identity api_url %q", rawURL)
	}
	return u.Scheme + "://" + u.Host, nil
}

func (h hookHost) applyPlannedHook(ctx context.Context, key string, in hooks.Invocation) error {
	c := h.c
	var auto *domain.RunAutomation
	switch {
	case in.Run != "":
		run, f, err := c.loadRun(ctx, in.Run)
		if err != nil {
			return err
		}
		auto = f.Automation
		if err := hooks.CheckRunScope(f.Automation); err != nil {
			return err
		}
		if slices.Contains(auto.Applied, key) {
			return nil
		}
		// A reload since the plan was journaled: a run that follows the
		// live callbacks moves to them first. The move changes the run, so
		// this plan is superseded and its callback runs again under them.
		if moved, _, err := c.followLiveLocked(ctx, run, f); err != nil {
			return err
		} else if moved.Revision != run.Revision {
			return fmt.Errorf("%w: run moved to the live callbacks", domain.ErrConflict)
		}
	case len(in.Plan.Tickets) > 0:
		// Stable IDs were journaled before Apply. The graph is all-or-nothing.
		if _, err := c.store.Get(ctx, in.Plan.Tickets[0].ID); err == nil {
			return nil
		} else if !errors.Is(err, domain.ErrNotFound) {
			return err
		}
	case len(in.Plan.Comments) > 0:
		// A comment-only plan has no ticket to find: look for its first
		// comment by this invocation's actor.
		first := in.Plan.Comments[0]
		comments, err := store.Comments(ctx, c.store, first.TicketID)
		if err != nil {
			return err
		}
		for _, cm := range comments {
			if cm.Author == "automation:"+key && cm.Body == first.Body {
				return nil
			}
		}
	}
	if err := c.liveHooks().CheckPlan(ctx, c.store, in, auto); err != nil {
		return err
	}
	_, err := c.store.Apply(ctx, "automation:"+key, *in.Plan)
	if err != nil {
		return fmt.Errorf("apply hook actions: %w", err)
	}
	return nil
}

// ReadTickets serves tickets(), runs() and sessions(): a read of the whole
// store, as the controller sees it. Hooks are trusted code; writes still go
// through returned actions. A trigger or workflow callback's pool and
// workflow names map to its pack instance's prefixed names, as
// create_ticket and start_run resolve them, so an instance reads its own
// pools (#1221).
func (h hookHost) ReadTickets(ctx context.Context, owner string, q automation.TicketQuery) ([]any, error) {
	c := h.c
	if owner != "" {
		cfg := c.liveHooks().Config
		q.Pool = cfg.HookReadName(owner, "pool", q.Pool)
		q.Workflow = cfg.HookReadName(owner, "workflow", q.Workflow)
	}
	f := store.Filter{
		Kind: domain.Kind(q.Kind), Project: q.Project, Pool: q.Pool, Label: q.Label,
		Workflow: q.Workflow, Key: q.Key, State: q.State, ParentID: q.Parent, Holder: q.Holder,
		Order: store.Order(q.Order), Limit: q.Limit, Ready: q.Ready,
	}
	for _, status := range q.Statuses {
		f.Statuses = append(f.Statuses, domain.Status(status))
	}
	for _, k := range slices.Sorted(maps.Keys(q.Meta)) {
		pack, key, _ := strings.Cut(k, ".")
		f.Meta = append(f.Meta, store.MetaMatch{Pack: pack, Key: key, Value: q.Meta[k]})
	}
	ts, err := c.store.List(ctx, f)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(ts)
	if err != nil {
		return nil, err
	}
	var list []any
	if err := hooks.DecodeJSON(data, &list); err != nil {
		return nil, err
	}
	if list == nil {
		list = []any{}
	}
	if !q.Comments || len(ts) == 0 {
		return list, nil
	}
	// One query for all of them, not one Thread read per ticket.
	ids := make([]string, len(ts))
	for i, t := range ts {
		ids[i] = t.ID
	}
	byTicket, err := c.store.CommentsFor(ctx, ids)
	if err != nil {
		return nil, err
	}
	for i, t := range ts {
		cs := make([]any, 0, len(byTicket[t.ID]))
		for _, c := range byTicket[t.ID] {
			cs = append(cs, map[string]any{
				"id": json.Number(strconv.FormatInt(c.ID, 10)), "author": c.Author, "body": c.Body,
				"created_at": c.CreatedAt.Format(time.RFC3339Nano),
			})
		}
		if m, ok := list[i].(map[string]any); ok {
			m["comments"] = cs
		}
	}
	return list, nil
}
