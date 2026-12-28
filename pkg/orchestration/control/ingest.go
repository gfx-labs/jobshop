package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Ingest drain RPCs (#335, #679, docs/notes/679-ingest-queue.md). The
// spool, the drain loop and the notifier are pkg/orchestration/ingest/queue;
// these handlers check the caller and call it.

// pumpDrain drains on a timer and on wakeups until the controller stops.
// stop closes the spool once every writer is done.
func (c *Controller) pumpDrain() { c.queue().RunDrain(store.WithCaller(c.ctx, "ingest_drain")) }

// queueHost is the controller as queue.Host.
type queueHost struct{ c *Controller }

func (h queueHost) Clock() clock.Clock               { return h.c.clk() }
func (h queueHost) Store() store.Store               { return h.c.store }
func (h queueHost) SpoolPath() string                { return h.c.config().Ingest.SpoolPath(h.c.root) }
func (h queueHost) WakeWaits(its []domain.InboxItem) { h.c.waits.Items(its) }
func (h queueHost) Drained(its []domain.InboxItem) {
	h.c.linearSvc().Delivered(its)
	h.c.azdoWebhookDelivered(its)
}

// Ingest split mode (#443, docs/notes/443-ingest-workers.md). With
// ingest.workers external the controller does not admit; `jobshop ingest
// work` processes claim pending items over the admin socket, run the
// hooks themselves and report the run. The controller keeps every store
// write: the claim, the needs-human ticket for a hold and the state. The
// worker loop, heartbeats and hook runner are pkg/orchestration/ingest/queue;
// the heartbeats are in memory, so after a controller restart the missing
// worker clock starts at the restart.

// ingestClaim leases one pending item to an external worker.
func (c *Controller) ingestClaim(ctx context.Context, sc scope, p rpc.IngestClaimParams) (any, error) {
	if err := requireAdmin(sc, "ingest claim"); err != nil {
		return nil, err
	}
	if err := rpc.ValidWorker(p.Worker); err != nil {
		return rpc.IngestClaimResult{}, err
	}
	cfg := c.config()
	if !cfg.Ingest.External() {
		c.queue().Beat(p, false, false)
		return rpc.IngestClaimResult{}, fmt.Errorf("%w: ingest.workers is not external; the controller admits", domain.ErrConflict)
	}
	hks := queue.Hooks(cfg)
	lease := queue.Lease(hks)
	it, err := ingest.InboxClaim(ctx, c.store, []string{domain.InboxPending}, queue.WorkerPrefix+p.Worker, lease)
	if errors.Is(err, domain.ErrNotFound) {
		c.queue().Beat(p, false, false)
		return rpc.IngestClaimResult{}, nil
	}
	if err != nil {
		return rpc.IngestClaimResult{}, err
	}
	c.queue().Beat(p, true, false)
	_, answered := c.humanAnswer(ctx, it.DeliveryID)
	return rpc.IngestClaimResult{Item: &it, Hooks: hks, Project: cfg.DefaultProject, Answered: answered, LeaseMS: lease.Milliseconds()}, nil
}

// ingestAdmit stores a worker's run for an item it still leases.
func (c *Controller) ingestAdmit(ctx context.Context, sc scope, p rpc.IngestAdmitParams) (any, error) {
	if err := requireAdmin(sc, "ingest admit"); err != nil {
		return nil, err
	}
	if err := rpc.ValidWorker(p.Worker); err != nil {
		return domain.InboxItem{}, err
	}
	var run queue.Run
	if err := json.Unmarshal(p.Run, &run); err != nil {
		return domain.InboxItem{}, fmt.Errorf("%w: run: %w", domain.ErrInvalid, err)
	}
	it, err := ingest.InboxGet(ctx, c.store, p.ID)
	if err != nil {
		return domain.InboxItem{}, err
	}
	// The worker may not move the item to another delivery.
	run.Event.On, run.Event.DeliveryID, run.Event.Source = queue.On, it.DeliveryID, it.Source
	if run.Results == nil {
		run.Results = []queue.Result{}
	}
	if err := c.finishAdmission(ctx, it, queue.WorkerPrefix+p.Worker, run); err != nil {
		return domain.InboxItem{}, err
	}
	c.queue().Beat(rpc.IngestClaimParams{Worker: p.Worker}, false, true)
	return ingest.InboxGet(ctx, c.store, p.ID)
}

// ingestDispatchMethod dispatches admitted rows for `jobshop ingest work
// --dispatch` (#633). The rows are claimed under the worker's own holder,
// so its leases fence it against the controller and other workers like
// any dispatcher; the dispatch/<row id> write key keeps a row whose lease
// expired mid-hand-off from being delivered twice.
func (c *Controller) ingestDispatchMethod(ctx context.Context, sc scope, p rpc.IngestClaimParams) (any, error) {
	if err := requireAdmin(sc, "ingest dispatch"); err != nil {
		return nil, err
	}
	if err := rpc.ValidWorker(p.Worker); err != nil {
		return rpc.IngestDispatchResult{}, err
	}
	c.queue().Beat(p, false, false)
	n, err := c.dispatchAll(ctx, queue.WorkerPrefix+p.Worker)
	if err != nil {
		return rpc.IngestDispatchResult{}, err
	}
	return rpc.IngestDispatchResult{Dispatched: n}, nil
}

// ingestWorkersMethod lists the external workers' heartbeats.
func (c *Controller) ingestWorkersMethod(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, "attention", "ingest workers"); err != nil {
		return nil, err
	}
	counts, err := ingest.InboxCounts(ctx, c.store)
	if err != nil {
		return rpc.IngestWorkersResult{}, err
	}
	mode := cmp.Or(c.config().Ingest.Workers, config.IngestWorkersInternal)
	return rpc.IngestWorkersResult{Mode: mode, Workers: c.queue().Workers(), Counts: counts}, nil
}

// ingestDrainMethod is `jobshop ingest drain`: one drain pass through the
// admin socket, for running it on demand or from outside the controller.
func (c *Controller) ingestDrainMethod(ctx context.Context, sc scope, p rpc.IngestDrainParams) (any, error) {
	if err := requireAdmin(sc, "ingest drain"); err != nil {
		return nil, err
	}
	var res ingest.DrainResult
	var err error
	if p.Spool != "" {
		res, err = c.queue().DrainFile(ctx, c.root.Path(p.Spool))
	} else {
		res, err = c.queue().DrainOnce(ctx)
	}
	if err != nil {
		return rpc.IngestDrainResult{}, err
	}
	return rpc.IngestDrainResult{Moved: res.Moved, Fresh: res.Fresh, Bad: res.Bad}, nil
}

// ingestNotify is a receiver's append signal (#679): `ingest serve`
// calls it after each new spool row, so the drain runs now.
func (c *Controller) ingestNotify(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "ingest notify"); err != nil {
		return nil, err
	}
	c.queue().WakeDrain()
	return nil, nil
}

// ingestNext is the inbox long poll (#679): it blocks until the inbox
// changed since p.After (an append or an admission), the timeout, or
// controller stop. External workers run a pass after each return.
func (c *Controller) ingestNext(ctx context.Context, sc scope, p rpc.IngestNextParams) (any, error) {
	if err := requireAdmin(sc, "ingest next"); err != nil {
		return nil, err
	}
	return c.queue().Next(ctx, p.After, time.Duration(p.TimeoutMS)*time.Millisecond), nil
}

// lastWorkerBeat is the newest heartbeat, or the controller's start when
// no worker has called since.
func (c *Controller) lastWorkerBeat() time.Time { return c.queue().LastBeat(c.started) }

// ingestAttention lists a missing external worker and an admission
// backlog. The same conditions are the ingest_worker and
// ingest_backlog scan signals.
func (c *Controller) ingestAttention(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	var items []rpc.AttentionItem
	if f, ok := c.missingWorker(cfg); ok {
		items = append(items, rpc.AttentionItem{Kind: rpc.AttentionIngest, ID: "ingest-worker", Title: f.Detail, Since: c.lastWorkerBeat()})
	}
	f, ok, err := c.ingestBacklog(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if ok {
		items = append(items, rpc.AttentionItem{Kind: rpc.AttentionIngest, ID: "ingest-backlog", Title: f.Detail, Since: c.now().Add(-cfg.Ingest.BacklogAfter.Or(config.DefaultBacklogAfter))})
	}
	return items, nil
}

// missingWorker: external mode and no worker heartbeat for
// ingest.worker_missing.
func (c *Controller) missingWorker(cfg *config.Config) (triggers.Finding, bool) {
	in := cfg.Ingest
	if !in.External() && !in.ExternalDispatch() {
		return triggers.Finding{}, false
	}
	last := c.lastWorkerBeat()
	if c.now().Sub(last) < in.WorkerMissing.Or(config.DefaultWorkerMissing) {
		return triggers.Finding{}, false
	}
	return triggers.Finding{
		Signal: config.SignalIngestWorker, Subject: "ingest-worker@" + last.UTC().Format("20060102T150405Z"),
		Detail: fmt.Sprintf("ingest.workers or ingest.dispatch is external and no `jobshop ingest work` has called for %s; pending items are not admitted or admitted ones not dispatched", triggers.Ago(c.now(), last)),
	}, true
}

// ingestBacklog: more than ingest.backlog_max pending items older than
// ingest.backlog_after.
func (c *Controller) ingestBacklog(ctx context.Context, cfg *config.Config) (triggers.Finding, bool, error) {
	in := cfg.Ingest
	age := in.BacklogAfter.Or(config.DefaultBacklogAfter)
	n, err := ingest.InboxCountOlder(ctx, c.store, domain.InboxPending, c.now().Add(-age))
	if err != nil || n <= int64(in.BacklogMax) {
		return triggers.Finding{}, false, err
	}
	return triggers.Finding{
		Signal: config.SignalIngestBacklog, Subject: "ingest-backlog",
		Detail: fmt.Sprintf("%d pending inbox items older than %s (ingest.backlog_max %d)", n, age, in.BacklogMax),
	}, true, nil
}

// signalIngest checks worker availability or backlog age for a trigger scan.
func (c *Controller) signalIngest(ctx context.Context, cfg *config.Config, signal string) ([]triggers.Finding, error) {
	if signal == config.SignalIngestWorker {
		if f, ok := c.missingWorker(cfg); ok {
			return []triggers.Finding{f}, nil
		}
		return nil, nil
	}
	f, ok, err := c.ingestBacklog(ctx, cfg)
	if !ok {
		return nil, err
	}
	return []triggers.Finding{f}, nil
}

// recordInboxGauges records inbox counts by state and live workers.
func (c *Controller) recordInboxGauges(ctx context.Context, cfg *config.Config) {
	if c.metrics == nil {
		return
	}
	counts, err := ingest.InboxCounts(ctx, c.store)
	if err != nil {
		return
	}
	for st, n := range counts {
		c.metrics.Inbox.Record(ctx, n, metric.WithAttributes(telemetry.AttrState.String(st)))
	}
	c.metrics.IngestWorkers.Record(ctx, c.queue().Live(c.now().Add(-cfg.Ingest.WorkerMissing.Or(config.DefaultWorkerMissing))))
}

// The queue coordinates admission and dispatch (#442). The controller
// holds the leases, writes delivery keys and acknowledges delivered rows.
const (
	dispatchHolder = "dispatch"
	dispatchLease  = 5 * time.Minute
	// dispatchKeyOp is the write key op that makes a comment delivery
	// happen once per delivery id, even if a lease expires mid-hand-off.
	dispatchKeyOp = "inbox.dispatch"
)

// ingestPass handles the admission and dispatch stages enabled for this controller.
func (c *Controller) ingestPass(ctx context.Context) {
	c.queue().IngestPass(ctx, queue.Pass{
		Config: c.config, ReleaseAnswered: c.releaseAnswered, AdmitNext: c.admitNext,
		Dispatch: func(ctx context.Context) (int, error) { return c.dispatchAll(ctx, dispatchHolder) },
	})
}

// dispatchAll leases admitted rows under holder and delivers them in batches.
func (c *Controller) dispatchAll(ctx context.Context, holder string) (int, error) {
	return c.queue().DispatchAll(ctx, holder, queue.Dispatch{
		Claim: func(ctx context.Context, holder string) (domain.InboxItem, error) {
			return ingest.InboxClaim(ctx, c.store, []string{domain.InboxAdmitted}, holder, dispatchLease)
		},
		EnqueueHooks: c.enqueueHookEvents,
		Done:         c.inboxDone,
		Events:       func(rows []domain.InboxItem) { c.triggerEngine().Events(rows) },
		Activity:     c.dispatchActivity,
		Comments:     c.dispatchComments,
	})
}

// inboxDone marks rows dispatched. A lost lease is logged: the row is then
// claimed again, and the consumers are idempotent.
func (c *Controller) inboxDone(ctx context.Context, holder string, rows []domain.InboxItem) {
	for _, it := range rows {
		if _, err := ingest.InboxSetState(ctx, c.store, it.ID, holder, store.InboxUpdate{State: domain.InboxDispatched}); err != nil {
			c.log.WarnContext(ctx, "dispatch: mark dispatched", "delivery", it.DeliveryID, "err", err)
		}
	}
}

// dispatchComments delivers admitted poller comments, grouped by thread
// so a thread's news arrives as one message, as the poller used to send.
func (c *Controller) dispatchComments(ctx context.Context, holder string, rows []domain.InboxItem) {
	cfg := c.config()
	if cfg.Subscriptions == nil {
		c.inboxDone(ctx, holder, rows)
		return
	}
	now := c.now()
	window := config.Duration(cfg.Subscriptions.ResumeWindow, threads.DefaultResume)
	engine := c.threadEngine()
	_, byThread, _, err := engine.Followers(ctx, window, now)
	if err != nil {
		c.log.WarnContext(ctx, "dispatch: followers", "err", err)
		return // leases expire; retried
	}
	groups, skip := queue.GroupComments(rows, byThread, engine.Ignored, func(key, delivery string) (bool, error) {
		wk, err := writekey.Claim(ctx, c.store, key, dispatchKeyOp, holder)
		if err != nil {
			c.log.WarnContext(ctx, "dispatch: write key", "delivery", delivery, "err", err)
			return false, err
		}
		return wk.Done, nil
	})
	c.inboxDone(ctx, holder, skip)
	for _, g := range groups {
		k := g.ThreadKey
		if err := c.deliverThread(ctx, g.Thread, g.Comments, byThread[k], now, window); err != nil {
			c.log.WarnContext(ctx, "subscriptions: deliver", "thread", k, "err", err)
			continue // leases expire; retried
		}
		for _, key := range g.Keys {
			if _, err := writekey.Finish(ctx, c.store, key, "delivered"); err != nil {
				c.log.WarnContext(ctx, "dispatch: finish write key", "key", key, "err", err)
			}
		}
		c.inboxDone(ctx, holder, g.Rows)
	}
}

// dispatchActivity adds admitted activity items to the feed and checks
// merges for reverts.
func (c *Controller) dispatchActivity(ctx context.Context, rows []domain.InboxItem) {
	if c.config().Activity != nil {
		c.activitySvc().Admit(ctx, queue.AdmittedActivity(rows))
	}
}

// Pollers only write the inbox (#335, #442). Each find gets a stable
// synthetic delivery id and, for comments, the natural key the drain gives
// the webhook copy. The dispatcher delivers admitted rows.

// inboxComment records a subscription poller comment. A webhook copy
// already stored under the same natural key is not dispatched (the
// dispatcher only delivers poller rows), so the poller then stores its
// own row without the natural key.
func (c *Controller) inboxComment(ctx context.Context, th threads.Thread, cm threads.Comment) error {
	it, err := queue.PolledComment(c.now(), th, cm)
	if err != nil {
		return err
	}
	return c.queue().PutPolled(ctx, it)
}

// inboxActivity submits polled activity to the same admission path as webhooks.
func (c *Controller) inboxActivity(ctx context.Context, items []rpc.ActivityItem) {
	if len(items) == 0 {
		return
	}
	its := queue.PolledActivity(items, c.now)
	if err := c.queue().PutBatch(ctx, its); err != nil {
		c.log.WarnContext(ctx, "inbox: activity write", "items", len(its), "err", err)
	}
}

// Intake hooks (#288): Linear issue text is untrusted. Before it reaches
// a prompt (a run started for a Linear issue, a Linear comment delivered
// to a subscriber) the on: intake hooks read it. Anything but allow keeps
// it out: the run is not started or the comment not delivered, the Linear
// issue gets the needs-human label and a needs-human ticket lands on the
// attention list. Closing that ticket done approves the issue's text.

// intakeExtra is hooks.GuardEvent.Extra for on: intake.
type intakeExtra struct {
	Source string `json:"source"`
	Issue  string `json:"issue"`
	Author string `json:"author,omitempty"`
	Text   string `json:"text"`
}

func hasIntakeHooks(cfg *config.Config) bool {
	return slices.ContainsFunc(cfg.Hooks, func(h config.Hook) bool { return h.On == config.HookIntake })
}

// intake runs the intake hooks on x and handles a refusal. key names the
// decision so a human's answer on the filed ticket is found again. It
// returns the answer; allow means the text may reach a prompt.
func (c *Controller) intake(ctx context.Context, cfg *config.Config, project, key string, x intakeExtra) hooks.Answer {
	if r, ok := c.askedHuman(ctx, key); ok {
		return hooks.Answer{Decision: r.Decision, Reason: r.Reason}
	}
	raw, err := json.Marshal(x)
	if err != nil {
		return hooks.Answer{Decision: domain.GuardDeny, Reason: "intake event: " + err.Error()}
	}
	a := c.runHooks(ctx, cfg, hooks.GuardEvent{On: config.HookIntake, Target: x.Issue, Project: project, Extra: raw})
	if a.Decision != domain.GuardAllow {
		c.refuseIntake(ctx, cfg, project, key, x, a)
	}
	return a
}

// intakeIssue checks a Linear issue's title, description and comments
// before a run starts for it. A read failure is deny (fail closed).
func (c *Controller) intakeIssue(ctx context.Context, cfg *config.Config, project, key string) hooks.Answer {
	x := intakeExtra{Source: "run_start", Issue: key}
	is, err := c.linearIssue(ctx, cfg, key)
	if err != nil {
		a := hooks.Answer{Decision: domain.GuardDeny, Reason: "intake: read " + key + ": " + err.Error()}
		c.refuseIntake(ctx, cfg, project, "intake/"+key, x, a)
		return a
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n\n%s\n", is.Title, is.Description)
	for _, cm := range is.Comments {
		if cm.Self {
			continue
		}
		fmt.Fprintf(&b, "\n[%s] %s:\n%s\n", cm.CreatedAt.UTC().Format(time.RFC3339), cm.Author, cm.Body)
	}
	x.Text = b.String()
	return c.intake(ctx, cfg, project, "intake/"+key, x)
}

// intakeRun gates a run start for a Linear or Azure DevOps workflow. Started
// from a pass (a trigger), the read and hooks run outside the tick like a
// check (JOB-103): the start returns triggers.ErrCheckPending and the replay has
// the answer.
func (c *Controller) intakeRun(ctx context.Context, cfg *config.Config, plan workflow.RunPlan) error {
	if !hasIntakeHooks(cfg) {
		return nil
	}
	if plan.Workflow.Tracker == config.TrackerAzDO {
		ref, ok := domain.TicketIssueRef(plan.Meta)
		if !ok {
			return nil
		}
		res, err := triggers.OffTick(ctx, triggers.Need{
			Key: "intake\x00" + plan.Project + "\x00" + ref.CanonicalKey(), Poller: "intake", Timeout: intakeTimeout,
			Run: func(ctx context.Context) triggers.Result {
				return triggers.Result{Val: c.intakeExternalIssue(ctx, cfg, plan.Project, ref)}
			},
		})
		if err != nil {
			return err
		}
		a, _ := res.Val.(hooks.Answer)
		if a.Decision == domain.GuardAllow {
			return nil
		}
		return fmt.Errorf("%w: intake hook %s for %s: %s", rpc.ErrForbidden, a.Decision, ref.CanonicalKey(), a.Reason)
	}
	if plan.Workflow.Tracker != config.TrackerLinear {
		return nil
	}
	key := domain.MetaString(plan.Meta, "linear", "issue")
	res, err := triggers.OffTick(ctx, triggers.Need{
		Key: "intake\x00" + plan.Project + "\x00" + key, Poller: "intake", Timeout: intakeTimeout,
		Run: func(ctx context.Context) triggers.Result {
			return triggers.Result{Val: c.intakeIssue(ctx, cfg, plan.Project, key)}
		},
	})
	if err != nil {
		return err
	}
	a, _ := res.Val.(hooks.Answer)
	if a.Decision == domain.GuardAllow {
		return nil
	}
	return fmt.Errorf("%w: intake hook %s for %s: %s", rpc.ErrForbidden, a.Decision, key, a.Reason)
}

// intakeTimeout bounds an intake check: the Linear read and the hooks,
// each with its own timeout.
const intakeTimeout = 5 * time.Minute

func (c *Controller) linearIssue(ctx context.Context, cfg *config.Config, key string) (linear.Issue, error) {
	cl, err := c.linearClientIn(cfg, key)
	if err != nil {
		return linear.Issue{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	return cl.GetIssue(ctx, key)
}

func (c *Controller) intakeExternalIssue(ctx context.Context, cfg *config.Config, project string, ref domain.IssueRef) hooks.Answer {
	key := ref.CanonicalKey()
	x := intakeExtra{Source: "run_start", Issue: key}
	tr, ok := c.trackers().Get(ref.Provider)
	if !ok {
		a := hooks.Answer{Decision: domain.GuardDeny, Reason: "intake: unknown tracker " + ref.Provider}
		c.refuseExternalIntake(ctx, cfg, project, "intake/"+key, ref, x, a)
		return a
	}
	tctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	is, err := tr.GetIssue(tctx, ref)
	cancel()
	if err != nil {
		a := hooks.Answer{Decision: domain.GuardDeny, Reason: "intake: read " + key + ": " + err.Error()}
		c.refuseExternalIntake(ctx, cfg, project, "intake/"+key, ref, x, a)
		return a
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n\n%s\n", is.Title, is.Description)
	for _, cm := range is.Comments {
		if cm.Self {
			continue
		}
		fmt.Fprintf(&b, "\n[%s] %s:\n%s\n", cm.At.UTC().Format(time.RFC3339), cm.Author, cm.Body)
	}
	x.Text = b.String()
	if r, ok := c.askedHuman(ctx, "intake/"+key); ok {
		return hooks.Answer{Decision: r.Decision, Reason: r.Reason}
	}
	raw, err := json.Marshal(x)
	if err != nil {
		return hooks.Answer{Decision: domain.GuardDeny, Reason: "intake event: " + err.Error()}
	}
	a := c.runHooks(ctx, cfg, hooks.GuardEvent{On: config.HookIntake, Target: x.Issue, Project: project, Extra: raw})
	if a.Decision != domain.GuardAllow {
		c.refuseExternalIntake(ctx, cfg, project, "intake/"+key, ref, x, a)
	}
	return a
}

func (c *Controller) refuseExternalIntake(ctx context.Context, cfg *config.Config, project, key string, ref domain.IssueRef, x intakeExtra, a hooks.Answer) {
	c.log.InfoContext(ctx, "intake refused", "issue", x.Issue, "source", x.Source, "decision", a.Decision, "reason", a.Reason)
	if w, ok := c.trackers().Writer(ref.Provider); ok {
		lctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := w.AddLabel(lctx, ref, triggers.NeedsHumanLabel)
		cancel()
		if err != nil {
			c.log.WarnContext(ctx, "intake: label", "issue", x.Issue, "err", err)
		}
	}
	open, err := c.store.List(ctx, store.Filter{MetaPack: hookMetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
	if err == nil && len(open) > 0 && open[0].Status != domain.StatusClosed {
		return
	}
	meta, err := json.Marshal(map[string]any{hookMetaPack: map[string]string{"key": key}, domain.MetaIssue: ref})
	if err != nil {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "An intake hook refused %s issue %s text (%s): %s\n\nReason: %s\n", ref.Provider, ref.String(), x.Source, a.Decision, a.Reason)
	labels := []string{triggers.NeedsHumanLabel}
	if a.Decision == domain.GuardAskHuman {
		labels = append(labels, attention.QuestionLabel)
		b.WriteString("\nQuestion: may this text reach an agent prompt?")
	}
	b.WriteString("\nClose done to allow it, close with any other resolution to keep it out.")
	if project == "" {
		project = cfg.DefaultProject
	}
	if _, err := store.Create(ctx, c.store, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Intake refused: " + ref.String(),
		Body: b.String(), Labels: labels, Meta: meta,
	}); err != nil {
		c.log.WarnContext(ctx, "intake: ticket", "issue", x.Issue, "err", err)
	}
}

// refuseIntake labels the Linear issue needs-human and files one
// needs-human ticket per key; ask_human also labels it a question.
func (c *Controller) refuseIntake(ctx context.Context, cfg *config.Config, project, key string, x intakeExtra, a hooks.Answer) {
	c.log.InfoContext(ctx, "intake refused", "issue", x.Issue, "source", x.Source, "decision", a.Decision, "reason", a.Reason)
	if cl, err := c.linearClientIn(cfg, x.Issue); err != nil {
		c.log.WarnContext(ctx, "intake: label", "issue", x.Issue, "err", err)
	} else {
		lctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := cl.AddLabel(lctx, x.Issue, triggers.NeedsHumanLabel)
		cancel()
		if err != nil {
			c.log.WarnContext(ctx, "intake: label", "issue", x.Issue, "err", err)
		}
	}
	open, err := c.store.List(ctx, store.Filter{MetaPack: hookMetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
	if err == nil && len(open) > 0 && open[0].Status != domain.StatusClosed {
		return
	}
	meta, err := json.Marshal(map[string]map[string]string{hookMetaPack: {"key": key}, "linear": {"issue": x.Issue}})
	if err != nil {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "An intake hook refused Linear issue %s text (%s): %s\n\nReason: %s\n", x.Issue, x.Source, a.Decision, a.Reason)
	if x.Author != "" {
		fmt.Fprintf(&b, "Author: %s\n", x.Author)
	}
	labels := []string{triggers.NeedsHumanLabel}
	if a.Decision == domain.GuardAskHuman {
		labels = append(labels, attention.QuestionLabel)
		b.WriteString("\nQuestion: may this text reach an agent prompt?")
	}
	b.WriteString("\nClose done to allow it, close with any other resolution to keep it out.")
	if project == "" {
		project = cfg.DefaultProject
	}
	prio := 1
	if _, err := store.Create(ctx, c.store, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Intake refused for " + x.Issue,
		Body: b.String(), Priority: &prio, Labels: labels, Meta: meta,
	}); err != nil {
		c.log.WarnContext(ctx, "intake: file ticket", "issue", x.Issue, "err", err)
	}
}

// Ingest admission (#348): the controller's half. The hook runner, the
// event and result types and the state decision live in
// pkg/orchestration/ingest/queue; these methods claim pending items, store a
// run's outcome and file the hold ticket, all store writes.

// releaseAnswered moves held items whose needs-human ticket is closed
// back to pending (#353). Admission only claims pending items; on the
// next claim admit reads the answer through askedHuman: done admits,
// any other resolution denies. Held is not pruned, so without this an
// answered item would stay held forever.
func (c *Controller) releaseAnswered(ctx context.Context) error {
	held, err := ingest.InboxList(ctx, c.store, store.InboxFilter{State: domain.InboxHeld, Limit: 200})
	if err != nil {
		return err
	}
	for _, it := range held {
		a, ok := c.askedHuman(ctx, "admission/"+it.DeliveryID)
		if !ok || a.Decision == domain.GuardAskHuman {
			continue
		}
		if _, err := ingest.InboxRequeue(ctx, c.store, it.ID, domain.InboxHeld, domain.InboxPending); err != nil {
			if errors.Is(err, domain.ErrConflict) {
				continue // moved or leased meanwhile
			}
			return err
		}
		c.log.InfoContext(ctx, "inbox admission released", "delivery", it.DeliveryID, "ticket", a.Ticket, "answer", a.Decision)
	}
	return nil
}

// admitNext claims one pending item and admits it. false: none pending.
func (c *Controller) admitNext(ctx context.Context) (bool, error) {
	cfg := c.config()
	hks := queue.Hooks(cfg)
	it, err := ingest.InboxClaim(ctx, c.store, []string{domain.InboxPending}, queue.Holder, queue.Lease(hks))
	if errors.Is(err, domain.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, answered := c.humanAnswer(ctx, it.DeliveryID)
	run := c.admissionRunner().Run(ctx, cfg.DefaultProject, hks, it, answered)
	return true, c.finishAdmission(ctx, it, queue.Holder, run)
}

// humanAnswer is a human's closed answer to an earlier hold of delivery.
func (c *Controller) humanAnswer(ctx context.Context, delivery string) (rpc.GuardResult, bool) {
	a, ok := c.askedHuman(ctx, "admission/"+delivery)
	if !ok || a.Decision == domain.GuardAskHuman {
		return rpc.GuardResult{}, false
	}
	return a, true
}

// admissionRunner runs the in-process hooks in the controller's root.
func (c *Controller) admissionRunner() queue.Runner {
	return queue.Runner{Dir: c.root.Dir, After: c.after}
}

// finishAdmission stores a run's outcome for an item holder leases,
// filing the needs-human ticket for a hold. A human's closed answer to
// an earlier hold overrides the validating hooks.
func (c *Controller) finishAdmission(ctx context.Context, it domain.InboxItem, holder string, run queue.Run) error {
	a, answered := c.humanAnswer(ctx, it.DeliveryID)
	state, admitted, results := queue.Settle(run, a, answered)
	if state == domain.InboxHeld {
		c.holdForHuman(ctx, "admission/"+it.DeliveryID, run.Event, strings.Join(run.Asks, "\n"))
	}
	raw, err := json.Marshal(results)
	if err != nil {
		return err
	}
	u := store.InboxUpdate{State: state, HookResults: raw}
	if state == domain.InboxAdmitted {
		u.Admitted = admitted
	}
	if _, err := ingest.InboxSetState(ctx, c.store, it.ID, holder, u); err != nil {
		return err
	}
	if state == domain.InboxAdmitted {
		// Dispatch-only workers long-poll for admitted items (#679).
		c.queue().Advance()
	}
	c.log.InfoContext(ctx, "inbox admission", "delivery", it.DeliveryID, "state", state, "by", holder)
	return nil
}

// holdForHuman files one needs-human ticket per held delivery, like a
// refused intake (#288). Closing it done admits the item when it is
// next claimed; any other resolution denies it.
func (c *Controller) holdForHuman(ctx context.Context, key string, ev queue.Event, reason string) {
	open, err := c.store.List(ctx, store.Filter{MetaPack: hookMetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
	if err == nil && len(open) > 0 && open[0].Status != domain.StatusClosed {
		return
	}
	meta, err := json.Marshal(map[string]map[string]string{hookMetaPack: {"key": key}})
	if err != nil {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "An admission hook asks a human about %s %s delivery %s", ev.Source, ev.Kind, ev.DeliveryID)
	if ev.RepoOrTeam != "" {
		fmt.Fprintf(&b, " in %s", ev.RepoOrTeam)
		if ev.Number != 0 {
			fmt.Fprintf(&b, "#%d", ev.Number)
		}
	}
	if ev.Actor != "" {
		fmt.Fprintf(&b, " by %s", ev.Actor)
	}
	fmt.Fprintf(&b, ".\n\nReason:\n%s\n\nQuestion: may this event reach an agent?\n", reason)
	b.WriteString("Close done to allow it, close with any other resolution to keep it out.")
	project := ev.Project
	if project == "" {
		project = c.config().DefaultProject
	}
	prio := 1
	if _, err := store.Create(ctx, c.store, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Admission held " + ev.Source + " delivery " + ev.DeliveryID,
		Body: b.String(), Priority: &prio, Labels: []string{triggers.NeedsHumanLabel, attention.QuestionLabel}, Meta: meta,
	}); err != nil {
		c.log.WarnContext(ctx, "admission: file ticket", "delivery", ev.DeliveryID, "err", err)
	}
}
