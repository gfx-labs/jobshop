package control

import (
	"context"
	"encoding/json"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) tracker() *tracker.Service {
	return c.services.tracker.get(triggerHost{c}.newTracker)
}

// Bind the callbacks once. Only the pollers and the webhook start new
// passes; a trigger in progress continues using its pass's config.
func (h triggerHost) newTracker() *tracker.Service {
	c := h.c
	return tracker.New(tracker.Dependencies{
		Root: c.root, Host: h, After: c.after, OffCalls: c.offCalls, Queue: c.queue,
		Credentials: trackerCredentials{c}, HostToken: &identity.HostToken{}, JWT: identity.JWTFor,
		IsOutage: identity.Outage, Outages: &c.outages, OutageProbe: c.opt.OutageProbe, StepEvent: c.stepEvent,
		ActivitySource: func() activity.Source { return c.activitySrc },
		ThreadSource:   func() threads.Source { return c.subSource },
		LinearURL:      func() string { return c.linearURL },
		IssueOpen:      c.ghIssueOpen,
		InboxActivity:  c.tickets().InboxActivity, InboxComment: c.tickets().InboxComment, Ingest: c.tickets().IngestPass,
		Changed: func(now time.Time) {
			if c.events != nil {
				c.events.Publish([]rpc.Event{{Kind: rpc.EventKindActivity, Time: now}})
			}
		},
		CommentOnce: c.commentOnce, Record: c.record, NotifySession: c.notifySession,
		OpenSession: c.openSessionTicket, SetPackMeta: c.tickets().SetPackMeta,
		Answer: func(ctx context.Context, p rpc.AnswerParams) error {
			_, err := c.answerQuestion(ctx, scope{admin: true, actor: "controller"}, p)
			return err
		},
		RunTriggers: c.webhookTriggers, StartRun: c.startTriggerRun, FindingTitle: c.findingTitle,
	})
}

type trackerCredentials struct{ c *Controller }

func (h trackerCredentials) CanMint() bool { return h.c.minter != nil }

func (h trackerCredentials) Token(ctx context.Context, name string, id config.Identity, target string) (rpc.IdentityTokenResult, error) {
	t, err := h.c.minter.Token(ctx, name, id, target)
	return rpc.IdentityTokenResult(t), err
}

func (h trackerCredentials) Renew(ctx context.Context, name string, id config.Identity, target, stale string) (rpc.IdentityTokenResult, error) {
	t, err := h.c.minter.Renew(ctx, name, id, target, stale)
	return rpc.IdentityTokenResult(t), err
}

func (h trackerCredentials) Probe(ctx context.Context, name string, id config.Identity, target string) error {
	return h.c.minter.Probe(ctx, name, id, target)
}

func (h trackerCredentials) Login(ctx context.Context, name string, id config.Identity) (string, error) {
	return h.c.minter.Login(ctx, name, id)
}

// For relayed comments and answers the store actor need not be the author.
func (c *Controller) notifySession(ctx context.Context, actor string, msg store.NewTicket, f domain.MessageFields) (domain.Ticket, error) {
	fields, err := json.Marshal(f)
	if err != nil {
		return domain.Ticket{}, err
	}
	msg.Kind, msg.Fields = domain.KindMessage, fields
	m, err := store.Create(ctx, c.store, actor, msg)
	if err == nil {
		c.super.wakeRunner(f.To)
	}
	return m, err
}

// The webhook runs the same trigger pass, under the same lock, as the tick.
func (c *Controller) webhookTriggers(ctx context.Context) {
	unlock := c.tickMu.Acquire(ctx, c.metrics, "webhook", "")
	defer unlock()
	if !c.super.drain.Load() {
		c.passStep(ctx, c.config(), "run_triggers", c.runTriggers)
	}
}

func (c *Controller) linearFor(cfg *config.Config, name string) *linear.Client {
	return c.tracker().LinearFor(cfg, name)
}

func (c *Controller) githubFor(name string, id config.Identity, repo string) *github.Client {
	return c.tracker().GitHubFor(name, id, repo)
}

func (c *Controller) githubForRepo(cfg *config.Config, name, repo string) (*github.Client, error) {
	return c.tracker().GitHubForRepo(cfg, name, repo)
}

func (c *Controller) githubOrHost(cfg *config.Config, name, repo string) *github.Client {
	return c.tracker().GitHubOrHost(cfg, name, repo)
}

func (c *Controller) githubApp(id config.Identity) *github.Client {
	return c.tracker().GitHubApp(id)
}

func (c *Controller) noteExistingPRs(ctx context.Context, step domain.Ticket, atClaim bool) {
	c.tracker().NoteExistingPRs(ctx, step, atClaim)
}

func (c *Controller) notePRRecorded(ctx context.Context, step domain.Ticket, body string) {
	c.tracker().NotePRRecorded(ctx, step, body)
}

func (c *Controller) rebaseResolution(ctx context.Context, step domain.Ticket) (string, string) {
	return c.tracker().RebaseResolution(ctx, step)
}

func (c *Controller) probeOutages(ctx context.Context, cfg *config.Config) {
	c.tracker().ProbeOutages(ctx, cfg)
}

func (c *Controller) releaseForOutage(ctx context.Context, cfg *config.Config, actor string, cl store.Claim, how, why string) (domain.Ticket, error) {
	return c.tracker().ReleaseForOutage(ctx, cfg, actor, cl, how, why)
}

func (c *Controller) signalLinearIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]triggers.Finding, error) {
	return c.tracker().SignalLinearIssues(ctx, cfg, sig)
}

func (c *Controller) sweepLinearAsks(ctx context.Context, cfg *config.Config) {
	c.tracker().Linear.SweepAsks(ctx, cfg)
}

func (c *Controller) sweepLinearAgentSessions(ctx context.Context, cfg *config.Config, force bool) {
	c.tracker().Linear.SweepSessions(ctx, cfg, force)
}

func (c *Controller) pumpPollers() {
	c.tracker().PumpPollers()
}

func (c *Controller) pumpSubscriptions() {
	c.tracker().PumpSubscriptions()
}

func (c *Controller) threadSrc() threads.Source {
	return c.tracker().ThreadSource()
}

func (c *Controller) activitySource() activity.Source {
	return c.tracker().ActivitySource()
}

func (c *Controller) activityList(ctx context.Context, sc scope, p rpc.ActivityListParams) (any, error) {
	if err := c.requireGrant(sc, "activity", "activity list"); err != nil {
		return nil, err
	}
	return c.tracker().ActivityList(ctx, p)
}

func (c *Controller) activityRecord(_ context.Context, sc scope, p rpc.ActivityRecordParams) (any, error) {
	actor := sc.session
	if actor == "" {
		actor = sc.actor
	}
	return c.tracker().ActivityRecord(actor, p)
}

func (c *Controller) identityList(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "identity list"); err != nil {
		return nil, err
	}
	return c.tracker().IdentityList(), nil
}

func (c *Controller) identityCheck(ctx context.Context, sc scope, p rpc.IdentityParams) (any, error) {
	if err := requireAdmin(sc, "identity check"); err != nil {
		return nil, err
	}
	return c.tracker().IdentityCheck(ctx, p)
}

func (c *Controller) identityToken(ctx context.Context, sc scope, p rpc.IdentityParams) (any, error) {
	return c.tracker().IdentityToken(ctx, tracker.Caller{Admin: sc.admin, Actor: sc.actor, Project: sc.project, Pool: sc.pool}, p)
}

func (c *Controller) linearIntakeRPC(_ context.Context, _ scope, p rpc.LinearIntakeParams) (any, error) {
	return c.tracker().LinearIntake(p)
}

func (c *Controller) linearTeamsRPC(_ context.Context, _ scope, _ struct{}) (any, error) {
	return c.tracker().LinearTeams(), nil
}

func (c *Controller) subscribe(ctx context.Context, sc scope, p rpc.SubscribeParams) (any, error) {
	return c.tracker().Subscribe(ctx, p, func(ctx context.Context, id string) (domain.Ticket, error) { return c.currentTicket(ctx, sc, id) })
}

// linearClientIn returns the shared client of the identity covering key's team under cfg.
func (c *Controller) linearClientIn(cfg *config.Config, key string) (*linear.Client, error) {
	return c.tracker().LinearClientIn(cfg, key)
}
