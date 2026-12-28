package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	// claimDenyDefer is how long a ticket a claim hook refused stays out of
	// the queue, so the session's next claim gets other work.
	claimDenyDefer = 10 * time.Minute
	// hookMetaPack marks ask-human tickets filed by a hook, keyed so a
	// repeated guard call finds the same ticket.
	hookMetaPack = "hook"
	// maxReasonMeta bounds a hook reason kept in meta.hook.
	maxReasonMeta = 500
	// syncRetention is how long a guard or desk handler's journal stays for automation show.
	syncRetention  = 72 * time.Hour
	syncPruneBatch = 500
)

// hookRuntime holds the durable hook engine and its single bounded drain.
type hookRuntime struct {
	engine *hooks.Engine
	worker hooks.Worker
}

func (c *Controller) hookState() *hookRuntime {
	return c.services.hooks.get(func() *hookRuntime { return newHookRuntime(c) })
}

func newHookRuntime(c *Controller) *hookRuntime {
	eng := hooks.New(c.store, hookHost{c}, c.root.Dir, c.now, c.log)
	return &hookRuntime{
		engine: eng,
		worker: hooks.Worker{
			Go:      c.wg.Go,
			Context: func() context.Context { return store.WithCaller(c.ctx, "hooks") },
			Enqueue: c.enqueueHookRuns,
			Process: eng.Process,
			Log:     c.log,
		},
	}
}

func (c *Controller) hookEngine() *hooks.Engine { return c.hookState().engine }

func (c *Controller) kickHooks() { c.hookState().worker.Kick() }

// liveHooks resolves the current runtime for asynchronous callbacks.
func (c *Controller) liveHooks() *hooks.Runtime { return c.live.Load().runtime }

// isolatedCommand is a command the controller runs for a hook, prompt rule,
// Desk exec, trigger check or command step (#810). Pool picks the sandbox,
// mapped user and cgroup limits sessions of that pool get; empty runs it
// unisolated (still its own process group, killed with ctx and with the
// controller).
type isolatedCommand struct {
	Argv []string
	Pool string
	// Dir is the working dir. With a sandbox it must be inside Own or be
	// bound rw by the pool; empty with a sandbox is a fresh scratch dir.
	Dir string
	// Own is bound rw in the sandbox (a run dir). Empty: a scratch dir
	// under the root, removed after.
	Own    string
	Env    []string // added to the environment (set inside a sandbox)
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Name   string // cgroup name prefix
	// Cfg is the config the pool's isolation comes from, required with
	// Pool: the pass's in pass code (JOB-104), else the live config.
	Cfg *config.Config
}

// runIsolated runs ic and returns its exit. err is a start failure, a
// setup failure (wrapping sandbox.ErrSetup) or a wait error; a non-zero exit is
// not an error.
func (c *Controller) runIsolated(ctx context.Context, ic isolatedCommand) (proc.Exit, error) {
	// One exec span per command: the program, what it is for (ic.Name) and
	// the exit, never the script, env or stdin (JOB-105).
	ctx, done := telemetry.StartExec(ctx, ic.Argv[0], ic.Name)
	ex, err := c.runIsolatedCmd(ctx, ic)
	code := ex.ExitCode
	if err != nil {
		code = -1
	}
	done(code, err)
	return ex, err
}

func (c *Controller) runIsolatedCmd(ctx context.Context, ic isolatedCommand) (proc.Exit, error) {
	spec := proc.Spec{Command: ic.Argv[0], Args: ic.Argv[1:], Dir: ic.Dir, Env: ic.Env}
	if ic.Pool != "" {
		cleanup, err := sandbox.IsolateSpec(&spec, sandbox.CommandSetup{
			Cfg: ic.Cfg, Pool: ic.Pool, Own: ic.Own, Name: ic.Name,
			TmpDir: filepath.Join(c.root.Dir, "tmp"),
			Exe:    c.hostExe,
			Cgroup: c.cgroups.Pool,
		})
		if cleanup != nil {
			defer cleanup()
		}
		if err != nil {
			return proc.Exit{}, fmt.Errorf("%w: %w", sandbox.ErrSetup, err)
		}
	}
	return sandbox.Run(ctx, spec, sandbox.Streams{Stdin: ic.Stdin, Stdout: ic.Stdout, Stderr: ic.Stderr})
}

func shArgv(command string) []string { return []string{"sh", "-c", command} }

// isolates reports whether pool has a sandbox, mapped user or cgroup
// limits for runIsolated to apply. A pool with none runs commands as
// before, in the root dir.
func isolates(cfg *config.Config, pool string) bool {
	if pool == "" {
		return false
	}
	iso := cfg.IsolationFor(pool)
	return cfg.SandboxFor(pool).Backend != "" || iso.User != nil || iso.Limits != nil
}

func exitText(ex proc.Exit) string {
	if ex.Signal != "" {
		return "signal " + ex.Signal
	}
	return fmt.Sprintf("%d", ex.ExitCode)
}

// hookCommands keeps sandbox and process-group mechanics behind the hook executor.
type hookCommands struct {
	c   *Controller
	cfg *config.Config
}

func (h hookCommands) ExecuteHook(ctx context.Context, command, pool string, body []byte) (hooks.CommandResult, error) {
	var stdout bytes.Buffer
	var stderr strings.Builder
	ic := isolatedCommand{Argv: shArgv(command), Pool: pool, Stdin: bytes.NewReader(body), Name: "hook", Cfg: h.cfg, Stdout: &stdout, Stderr: &stderr}
	if !isolates(h.cfg, pool) {
		ic.Pool, ic.Dir = "", h.c.root.Dir
	}
	ex, err := h.c.runIsolated(ctx, ic)
	return hooks.CommandResult{Output: stdout.Bytes(), Stderr: stderr.String(), ExitCode: ex.ExitCode, Signal: ex.Signal}, err
}

// runHooks runs every hook for the event in config order and returns the
// first answer that is not allow. No hooks means allow.
func (c *Controller) runHooks(ctx context.Context, cfg *config.Config, ev hooks.GuardEvent) hooks.Answer {
	for _, h := range cfg.Hooks {
		if !h.Applies(ev.On, ev.Action, ev.Pool) {
			continue
		}
		var a hooks.Answer
		if h.Handler != "" {
			a = c.runHookHandler(ctx, cfg, h, ev)
		} else {
			a = (hooks.Runner{Dir: c.root.Dir, After: c.after, Executor: hookCommands{c: c, cfg: cfg}}).Run(ctx, h, ev)
		}
		if a.Decision != domain.GuardAllow {
			c.log.InfoContext(ctx, "hook decision", "on", ev.On, "action", ev.Action, "session", ev.Session,
				"decision", a.Decision, "reason", a.Reason)
			return a
		}
	}
	return hooks.Answer{Decision: domain.GuardAllow}
}

func (c *Controller) guard(ctx context.Context, sc scope, p rpc.GuardParams) (any, error) {
	if p.Action == "" {
		return nil, fmt.Errorf("%w: action is required", domain.ErrInvalid)
	}
	ev := hooks.GuardEvent{
		On: config.HookAction, Action: p.Action, Target: p.Target, Detail: p.Detail,
		Session: sc.session, Pool: sc.pool, Project: sc.project, Extra: p.Extra,
	}
	if ev.Action == config.HookMerge {
		ev.On = config.HookMerge
	}
	if !sc.admin {
		if t, err := c.currentTicket(ctx, sc, ""); err == nil {
			ev.Ticket = &t
		}
	}
	key := strings.Join([]string{sc.actor, ev.Action, ev.Target}, "/")
	if r, ok := c.askedHuman(ctx, key); ok {
		return r, nil
	}
	a := c.runHooks(ctx, c.liveHooks().Config, ev)
	r := rpc.GuardResult{Decision: a.Decision, Reason: a.Reason}
	if a.Decision == domain.GuardAskHuman {
		t, err := c.fileAskHuman(ctx, ev, key, a.Reason)
		if err != nil {
			return nil, err
		}
		r.Ticket = t.ID
	}
	return r, nil
}

// askedHuman returns the answer of an earlier ask_human ticket for key.
func (c *Controller) askedHuman(ctx context.Context, key string) (rpc.GuardResult, bool) {
	seen, err := c.store.List(ctx, store.Filter{MetaPack: hookMetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
	if err != nil || len(seen) == 0 {
		return rpc.GuardResult{}, false
	}
	t := seen[0]
	r := rpc.GuardResult{Ticket: t.ID}
	switch {
	case t.Status != domain.StatusClosed:
		r.Decision, r.Reason = domain.GuardAskHuman, "waiting for a human on "+t.ID
	case t.Resolution == "done":
		r.Decision, r.Reason = domain.GuardAllow, "approved on "+t.ID
	default:
		r.Decision, r.Reason = domain.GuardDeny, fmt.Sprintf("refused on %s (%s)", t.ID, t.Resolution)
	}
	return r, true
}

func (c *Controller) fileAskHuman(ctx context.Context, ev hooks.GuardEvent, key, reason string) (domain.Ticket, error) {
	// session, ticket and reason tell an escalation chat who asked and why.
	short := strings.TrimSpace(reason)
	if len(short) > maxReasonMeta {
		short = short[:maxReasonMeta] + "..."
	}
	hm := map[string]string{"key": key, "session": ev.Session, "reason": short}
	if ev.Ticket != nil {
		hm["ticket"] = ev.Ticket.ID
	}
	meta, err := json.Marshal(map[string]map[string]string{hookMetaPack: hm})
	if err != nil {
		return domain.Ticket{}, err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "A guardrail hook asks a human before session %s does %q", ev.Session, ev.Action)
	if ev.Target != "" {
		fmt.Fprintf(&b, " on %s", ev.Target)
	}
	fmt.Fprintf(&b, ".\n\nReason: %s\n", reason)
	if ev.Detail != "" {
		fmt.Fprintf(&b, "\nDetail: %s\n", ev.Detail)
	}
	if ev.Ticket != nil {
		fmt.Fprintf(&b, "\nSession ticket: %s %s\n", ev.Ticket.ID, ev.Ticket.Title)
	}
	b.WriteString("\nClose done to allow, close with any other resolution to deny.")
	prio := 1
	project := ev.Project
	if project == "" {
		project = c.liveHooks().Config.DefaultProject
	}
	t, err := store.Create(ctx, c.store, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Approve " + ev.Action + " by " + ev.Session,
		Body: b.String(), Priority: &prio, Labels: []string{triggers.NeedsHumanLabel}, Meta: meta,
	})
	if err == nil {
		c.holdChat(ctx, t.ID)
	}
	return t, err
}

// claimHook runs claim hooks for a session claim; any answer but allow
// refuses the claim. ask_human on claim is a deny: there is no ticket to
// wait on before the claim exists.
func (c *Controller) claimHook(ctx context.Context, sc scope, t domain.Ticket) error {
	cfg := c.config()
	if sc.admin || len(cfg.Hooks) == 0 {
		return nil
	}
	a := c.runHooks(ctx, cfg, hooks.GuardEvent{On: config.HookClaim, Session: sc.session, Pool: sc.pool, Project: sc.project, Ticket: &t})
	if a.Decision == domain.GuardAllow {
		return nil
	}
	return forbidden("claim hook %s: %s", a.Decision, a.Reason)
}

// hooksFor returns the compiled hook runtime for cfg, or an error if a reload
// has already replaced cfg. It never returns another config's runtime.
func (c *Controller) hooksFor(cfg *config.Config) (*hooks.Runtime, error) {
	rt := c.live.Load().runtime
	if rt.Config != cfg {
		// A reload landed since cfg was read: its programs may differ.
		return nil, errors.New("configuration reloaded during the call; retry")
	}
	return rt, nil
}

// callHookSync runs a handler loaded with cfg: a guard hook, a desk command
// or a signal script. Its arguments go through JSON so the script sees
// plain dicts and lists; a nil map is an empty dict.
func (c *Controller) callHookSync(ctx context.Context, cfg *config.Config, name, entry string, timeout time.Duration, args ...any) (automation.Result, error) {
	rt, err := c.hooksFor(cfg)
	if err != nil {
		return automation.Result{}, err
	}
	program := rt.Programs[entry]
	if program == nil {
		return automation.Result{}, fmt.Errorf("handler %s is not loaded", entry)
	}
	values := make([]any, len(args))
	for i, arg := range args {
		if m, ok := arg.(map[string]any); ok && m == nil {
			arg = map[string]any{}
		}
		data, err := json.Marshal(arg)
		if err != nil {
			return automation.Result{}, err
		}
		if err := hooks.DecodeJSON(data, &values[i]); err != nil {
			return automation.Result{}, err
		}
	}
	return c.hookEngine().Sync(ctx, name, program, timeout, values...)
}

// runHookHandler answers a guard hook from its Starlark handler. It fails
// closed like a command hook: an error or a bad answer is deny, and an
// empty dict is allow.
func (c *Controller) runHookHandler(ctx context.Context, cfg *config.Config, h config.Hook, ev hooks.GuardEvent) hooks.Answer {
	result, err := c.callHookSync(ctx, cfg, "hooks."+ev.On, h.Handler, config.Duration(h.Timeout, 30*time.Second), ev, h.Args)
	if err != nil {
		return hooks.Answer{Decision: domain.GuardDeny, Reason: "hook " + h.Handler + ": " + err.Error()}
	}
	if len(result.Output) == 0 {
		return hooks.Answer{Decision: domain.GuardAllow}
	}
	decision, _ := result.Output["decision"].(string)
	reason, _ := result.Output["reason"].(string)
	switch decision {
	case domain.GuardAllow, domain.GuardDeny, domain.GuardAskHuman:
		return hooks.Answer{Decision: decision, Reason: reason}
	}
	return hooks.Answer{Decision: domain.GuardDeny, Reason: fmt.Sprintf("hook decision %q is not allow, deny or ask_human", decision)}
}

// pruneSync deletes old guard handler journals.
func (c *Controller) pruneSync(ctx context.Context, _ *config.Config) {
	now := c.now()
	if !c.cleanup.SyncDue(now) {
		return
	}
	n, err := c.hookEngine().PruneSync(ctx, now.Add(-syncRetention), syncPruneBatch)
	c.logPrune(ctx, "sync journal prune", "sync journal pruned", "invocations", int64(n), err)
}

// enqueueHookEvents runs before acknowledging ingress. Re-delivery is harmless.
func (c *Controller) enqueueHookEvents(ctx context.Context, items []domain.InboxItem) error {
	lc := c.liveHooks()
	for _, it := range items {
		ev := triggers.EventOf(it)
		for _, name := range slices.Sorted(maps.Keys(lc.Config.Triggers)) {
			tr := lc.Config.Triggers[name]
			if tr.Handler == "" || !triggers.On(tr, ev) {
				continue
			}
			program := lc.Programs[tr.Handler]
			if program == nil {
				return fmt.Errorf("trigger %s has no loaded hook", name)
			}
			payload := it.Admitted
			if len(payload) == 0 || string(payload) == "null" {
				payload = it.Payload
			}
			var object map[string]any
			if err := hooks.DecodeJSON(payload, &object); err != nil {
				return fmt.Errorf("trigger %s: payload must be a JSON object: %w", name, err)
			}
			event := &hooks.Event{Source: it.Source, Event: it.Kind, Delivery: it.DeliveryID, Repository: it.RepoOrTeam, Trigger: name, Payload: object, Fields: ev.Vars()}
			if err := c.hookEngine().Put(ctx, "event/"+name+"/"+it.Source+"/"+it.DeliveryID, hooks.Invocation{Trigger: name, Entry: tr.Handler, Digest: program.Digest(), Event: event, Args: tr.Args}); err != nil {
				return err
			}
		}
	}
	c.kickHooks()
	return nil
}

// enqueueHookRuns offers callbacks due on open workflows before each drain step.
func (c *Controller) enqueueHookRuns(ctx context.Context) error {
	return hooks.EnqueueRuns(ctx, c.store.List, c.hookEngine().Put)
}

// resumeHook restarts a run only after the engine checks external outcomes.
// The caller holds runMu.
func (c *Controller) resumeHook(ctx context.Context, actor string, run domain.Ticket, fields domain.RunFields) (bool, error) {
	if err := hooks.CheckRunScope(fields.Automation); err != nil {
		return false, err
	}
	key, err := c.hookEngine().Resume(ctx, run.ID, fields.Workflow, fields.Automation.Digest)
	if err != nil || key == "" {
		return false, err
	}
	if _, err := c.setRunState(ctx, actor, run, fields, domain.RunRunning, ""); err != nil {
		return false, err
	}
	_, _ = store.AddComment(ctx, c.store, actor, run.ID, "Resumed automation invocation "+key+" with recorded completed calls.")
	return true, nil
}

// runOnLive reports whether a callback run already runs under the live
// manifest: its pin, entry points and recorded reference scope match the
// active configuration. The scope is not part of the pin, so a reload that
// only adds or removes a pool or workflow reference also moves the run.
func runOnLive(lc *hooks.Runtime, f domain.RunFields) bool {
	w, ok := lc.Config.Workflows[f.Workflow]
	a := f.Automation
	if !ok || a == nil || !hooks.RunPinned(lc.Programs, lc.Config, f.Workflow, a.Digest) || a.OnStart != w.OnStart || a.OnStepCompleted != w.OnStepCompleted || a.Scope == nil {
		return false
	}
	live := lc.Config.HookScope("workflows." + f.Workflow)
	return maps.Equal(a.Scope.Pools, live.Pools) && maps.Equal(a.Scope.Workflows, live.Workflows)
}

// followLive moves an open run of a workflow that follows the live
// callbacks (no pin_callbacks, JOB-188) to the live manifest, so a reload
// never strands it. It returns the run as it stands after. A pinned
// workflow, or a run already on the live manifest, is returned as it is.
// The caller holds neither runMu nor any other lock.
func (c *Controller) followLive(ctx context.Context, run domain.Ticket, f domain.RunFields) (domain.Ticket, domain.RunFields, error) {
	lc := c.liveHooks()
	if f.Automation == nil || !hooks.FollowsLive(lc.Config, f.Workflow) || runOnLive(lc, f) {
		return run, f, nil
	}
	c.runMu.Lock()
	defer c.runMu.Unlock()
	// The run may have moved since the caller read it.
	t, err := c.store.Get(ctx, run.ID)
	if err != nil {
		return run, f, err
	}
	cur, err := domain.DecodeFields[domain.RunFields](t)
	if err != nil {
		return t, cur, err
	}
	return c.followLiveLocked(ctx, t, cur)
}

// followLiveLocked is followLive for a caller that holds runMu.
func (c *Controller) followLiveLocked(ctx context.Context, run domain.Ticket, f domain.RunFields) (domain.Ticket, domain.RunFields, error) {
	lc := c.liveHooks()
	if f.Automation == nil || run.Status == domain.StatusClosed || !hooks.FollowsLive(lc.Config, f.Workflow) || runOnLive(lc, f) {
		return run, f, nil
	}
	return c.repinRun(ctx, "controller", run, f)
}

// repinRun moves a callback workflow run to the live callback manifest: its
// pin, entries and the reference scope a callback may resolve. A pinned
// workflow's open runs otherwise stay stranded by a deploy, since the old
// manifest is gone; a workflow that follows the live callbacks calls this
// itself (followLive). The caller holds runMu, and for a pinned workflow has
// checked the admin socket. The run's progress (applied batches, completed
// steps) is kept; only the code and authority it runs under change, and the
// run says so.
func (c *Controller) repinRun(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields) (domain.Ticket, domain.RunFields, error) {
	a := f.Automation
	if a == nil {
		return t, f, fmt.Errorf("%w: run %s is not a callback workflow run", domain.ErrInvalid, t.ID)
	}
	lc := c.liveHooks()
	w, ok := lc.Config.Workflows[f.Workflow]
	pin := lc.Config.HookRunPins[f.Workflow]
	if !ok || w.OnStart == "" || pin == "" {
		return t, f, fmt.Errorf("%w: workflow %s is no longer a loaded callback workflow, so run %s cannot be repinned: cancel it", domain.ErrInvalid, f.Workflow, t.ID)
	}
	if runOnLive(lc, f) {
		return t, f, nil // already on the live manifest
	}
	old := a.Digest
	next := *a
	next.OnStart, next.OnStepCompleted, next.Digest = w.OnStart, w.OnStepCompleted, pin
	next.Scope = lc.Config.HookScope("workflows." + f.Workflow)
	f.Automation = &next
	t, err := c.writeRunFields(ctx, actor, t, f, "")
	if err != nil {
		return t, f, err
	}
	detail := fmt.Sprintf("%s, was %s", pin, old)
	if pin == old {
		detail = pin + ", reference scope updated"
	}
	_, _ = store.AddComment(ctx, c.store, actor, t.ID, fmt.Sprintf("Repinned to the live callback manifest (%s) by %s.", detail, actor))
	c.log.InfoContext(ctx, "run repinned", "run", t.ID, "workflow", f.Workflow, "by", actor)
	return t, f, nil
}

func (c *Controller) automationList(ctx context.Context, sc scope, p rpc.AutomationListParams) (any, error) {
	if !sc.admin {
		return nil, forbidden("automation audit requires the admin socket")
	}
	return c.hookEngine().List(ctx, hooks.ListFilter{Run: p.Run, Trigger: p.Trigger, State: p.State, Limit: p.Limit})
}

func (c *Controller) automationShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if !sc.admin {
		return nil, forbidden("automation audit requires the admin socket")
	}
	a, err := c.hookEngine().Show(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	return rpc.AutomationResult{Invocation: a.Invocation, Attempts: a.Attempts, Calls: a.Calls, Truncated: a.Truncated}, nil
}
