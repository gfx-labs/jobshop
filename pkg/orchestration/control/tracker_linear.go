package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// signalLinearIssues is the linear_issue_no_run scan signal.
func (c *Controller) signalLinearIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]triggers.Finding, error) {
	found, pending, err := c.linearSvc().Signal(ctx, cfg, sig)
	if pending {
		return nil, triggers.ErrCheckPending
	}
	if err != nil {
		return nil, err
	}
	out := make([]triggers.Finding, len(found))
	for i, f := range found {
		out[i] = triggers.Finding{Signal: config.SignalLinearIssueNoRun, Subject: f.Subject, Detail: f.Detail}
	}
	return out, nil
}

func (c *Controller) sweepLinearAsks(ctx context.Context, cfg *config.Config) {
	c.linearSvc().SweepAsks(ctx, cfg)
}

func (c *Controller) sweepLinearAgentSessions(ctx context.Context, cfg *config.Config, force bool) {
	c.linearSvc().SweepSessions(ctx, cfg, force)
}

// linearIntakeRPC is linear.intake (JOB-121): the states the
// linear_issue_no_run signals for p.Team take, so `linear create` can say
// when a new issue lands outside them. Open to every caller: it reads
// config only, and sessions are the ones creating issues.
func (c *Controller) linearIntakeRPC(_ context.Context, _ scope, p rpc.LinearIntakeParams) (any, error) {
	team := strings.TrimSpace(p.Team)
	if team == "" {
		return nil, fmt.Errorf("%w: linear.intake needs a team", domain.ErrInvalid)
	}
	watched, states := linearsvc.IntakeStates(c.config(), team)
	return rpc.LinearIntakeResult{Watched: watched, States: states}, nil
}

// linearTeamsRPC is linear.teams (JOB-201): the Linear teams of the host's
// identities, so a CLI call without --team can default it. Team keys only,
// no credentials; the token call still checks the caller may use the team.
func (c *Controller) linearTeamsRPC(_ context.Context, _ scope, _ struct{}) (any, error) {
	teams := c.config().ActivityTeams()
	if teams == nil {
		teams = []string{}
	}
	return rpc.LinearTeamsResult{Teams: teams}, nil
}

// linearAnswers takes replies to open questions' ask comments out of cs
// and answers those questions with them; the rest is returned for normal
// delivery. A failed answer leaves the reply in cs so it is not lost.
func (c *Controller) linearAnswers(ctx context.Context, th threads.Thread, cs []threads.Comment) []threads.Comment {
	if th.Linear == "" {
		return cs
	}
	replies := make([]linearsvc.Reply, len(cs))
	for i, cm := range cs {
		replies[i] = linearsvc.Reply{Parent: cm.Parent, Body: cm.Body, Author: threads.LinearAuthorPrefix + cm.Author}
	}
	taken := c.linearSvc().Answers(ctx, th.Linear, replies)
	var rest []threads.Comment
	for i, cm := range cs {
		if !taken[i] {
			rest = append(rest, cm)
		}
	}
	return rest
}

// linearHost connects Linear to the shared clients, inbox and subscriptions.
type linearHost struct{ c *Controller }

func (h linearHost) Config() *config.Config   { return h.c.config() }
func (h linearHost) Now() time.Time           { return h.c.now() }
func (h linearHost) Log() *slog.Logger        { return h.c.log }
func (h linearHost) Context() context.Context { return h.c.ctx }
func (h linearHost) Go(fn func())             { h.c.wg.Go(fn) }
func (h linearHost) CanMint() bool            { return h.c.minter != nil }

func (h linearHost) Client(name string) *linear.Client {
	return h.c.linearFor(h.c.config(), name)
}

func (h linearHost) ClientIn(cfg *config.Config, key string) (*linear.Client, error) {
	return h.c.linearClientIn(cfg, key)
}

func (h linearHost) OffGo(key, poller string, timeout time.Duration, fn func(ctx context.Context)) bool {
	return h.c.offCalls().Go(key, poller, timeout, false, func(ctx context.Context) any {
		fn(ctx)
		return nil
	})
}

func (h linearHost) OffTick(ctx context.Context, key, poller string, timeout time.Duration, run func(ctx context.Context) (any, error)) (any, bool, error) {
	res, err := triggers.OffTick(ctx, triggers.Need{
		Key: key, Poller: poller, Timeout: timeout,
		Run: func(ctx context.Context) triggers.Result {
			v, err := run(ctx)
			return triggers.Result{Val: v, Err: err}
		},
	})
	if errors.Is(err, triggers.ErrCheckPending) {
		return nil, true, nil
	}
	if err == nil {
		err = res.Err
	}
	return res.Val, false, err
}

func (h linearHost) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	return h.c.store.List(ctx, f)
}

func (h linearHost) Get(ctx context.Context, id string) (domain.Ticket, error) {
	return h.c.store.Get(ctx, id)
}

func (h linearHost) OpenNeedsHuman(ctx context.Context, kind domain.Kind) ([]domain.Ticket, error) {
	return h.c.store.List(ctx, store.Filter{Kind: kind, Status: domain.StatusOpen, Label: triggers.NeedsHumanLabel, Limit: 200})
}

func (h linearHost) IsQuestion(t domain.Ticket) bool {
	_, ok := question.Of(t)
	return ok
}

func (h linearHost) IsEscalation(t domain.Ticket) bool {
	return domain.MetaString(t.Meta, domain.MetaRun, "escalation") != ""
}

func (h linearHost) Comment(ctx context.Context, id, text string) error {
	_, err := store.AddComment(ctx, h.c.store, "controller", id, text)
	return err
}

func (h linearHost) Keys(project string) linear.KeyStore {
	return storeKeys{store: h.c.store, project: project}
}

func (h linearHost) AnswerQuestion(ctx context.Context, id, text, from string) error {
	_, err := h.c.answerQuestion(ctx, scope{admin: true, actor: "controller"}, rpc.AnswerParams{ID: id, Text: text, From: from})
	return err
}

func (h linearHost) IngestSecret(e config.IngestEndpoint) (ingest.Secret, error) {
	return ingest.SecretFor(h.c.root, h.c.config())(e)
}

func (h linearHost) Spool(ctx context.Context) (*ingest.Spool, error) {
	return h.c.queue().Spool(ctx)
}

func (h linearHost) WakeDrain()                      { h.c.queue().WakeDrain() }
func (h linearHost) RunTriggers(ctx context.Context) { h.c.webhookTriggers(ctx) }
func (h linearHost) PollThread(ctx context.Context, issue string) {
	h.c.pollSubscriptionThread(ctx, threads.Thread{Linear: issue})
}

// SetMeta replaces meta[pack] on id, conditional on the revision read.
func (h linearHost) SetMeta(ctx context.Context, id, pack string, v any) error {
	_, err := h.c.setPackMeta(ctx, "controller", id, pack, v)
	return err
}

// GitHubIssueOpen reads a GitHub issue's state as the identity covering
// its repo.
func (h linearHost) GitHubIssueOpen(ctx context.Context, cfg *config.Config, d linear.GitHubDep) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var v struct {
		State string `json:"state"`
	}
	if err := h.c.githubOrHost(cfg, "", d.Repo).Get(ctx, fmt.Sprintf("/repos/%s/issues/%d", d.Repo, d.Number), &v); err != nil {
		return false, err
	}
	return v.State == "open", nil
}

// storeKeys is linear.KeyStore on the store, named like a session's keys
// of the ticket's project.
type storeKeys struct {
	store   writekey.Store
	project string
}

func (k storeKeys) Claim(ctx context.Context, key, op string) (string, bool, bool, error) {
	w, err := writekey.Claim(ctx, k.store, writeKeyName(k.project, key), op, "controller")
	if err != nil {
		return "", false, false, err
	}
	return w.Result, w.Done, !w.Done && !w.New, nil
}

func (k storeKeys) Finish(ctx context.Context, key, result string) (string, error) {
	w, err := writekey.Finish(ctx, k.store, writeKeyName(k.project, key), result)
	if err != nil {
		return "", err
	}
	return w.Result, nil
}

type threadsHost struct{ c *Controller }

func (h threadsHost) Config() *config.Config { return h.c.config() }
func (h threadsHost) Now() time.Time         { return h.c.now() }
func (h threadsHost) Log() *slog.Logger      { return h.c.log }
func (h threadsHost) Store() store.Store     { return h.c.store }

func (h threadsHost) GitHub(repo string) *github.Client {
	return h.c.githubOrHost(h.c.config(), "", repo)
}

func (h threadsHost) LinearDo(ctx context.Context, name string, fn func(context.Context, *linear.Client) error) error {
	return h.c.linearSvc().Do(ctx, name, fn)
}

func (h threadsHost) Login(ctx context.Context, name string, id config.Identity) (string, error) {
	return h.c.minter.Login(ctx, name, id)
}

// threadSrc is the comment source: the test fake, else gh and Linear.
func (c *Controller) threadSrc() threads.Source {
	if c.threadSrcOverride != nil {
		return c.threadSrcOverride
	}
	reg := c.threadEngine().DefaultRegistry()
	for _, name := range c.trackers().Names() {
		if _, exists := reg[name]; exists {
			continue
		}
		if tr, ok := c.trackers().Get(name); ok {
			reg[name] = threads.TrackerSource{Tracker: tr}
		}
	}
	return reg
}

// pollSubscriptions runs one pass: register new threads, fetch new
// comments, deliver them.
func (c *Controller) pollSubscriptions(ctx context.Context, src threads.Source) {
	c.pollThreads(ctx, src, "")
}

// pollSubscriptionThread runs one pass over the single thread th, for a
// webhook that says it changed (#300). Off when subscriptions are.
func (c *Controller) pollSubscriptionThread(ctx context.Context, th threads.Thread) {
	c.pollThreads(ctx, c.threadSrc(), th.Key())
}

// pollThreads is a pass over every followed thread, or only the one keyed
// only when it is set. It writes each new comment to the inbox (#442);
// delivery is the dispatcher's, from admitted rows only, so admission
// hooks see and may rewrite or refuse every comment first.
func (c *Controller) pollThreads(ctx context.Context, src threads.Source, only string) {
	if c.threadEngine().Poll(ctx, src, only, c.inboxComment) {
		// Admit and dispatch now rather than on the pump's next wake.
		c.ingestPass(ctx)
	}
}

// deliverThread hands new human comments to the thread's owner.
func (c *Controller) deliverThread(ctx context.Context, th threads.Thread, cs []threads.Comment, fs []*threads.Follower, now time.Time, window time.Duration) error {
	o := threads.Owner(fs)
	t, err := c.store.Get(ctx, o.T.ID)
	if err != nil {
		return err
	}
	cs = c.linearAnswers(ctx, th, cs)
	if len(cs) == 0 {
		return nil
	}
	text := threads.Text(th, cs)
	author := threads.DeliveryAuthor(th, cs)
	if _, err := store.AddComment(ctx, c.store, author, t.ID, text); err != nil {
		return err
	}
	switch t.Status {
	case domain.StatusInProgress:
		// The working session gets it now: interrupt, deliver, then the
		// held ticket is prompted again (runner.work).
		_, err := c.notifySession(ctx, "controller", store.NewTicket{
			Project: t.Project,
			Title:   fmt.Sprintf("%s has new comments for %s", th.Name(), t.ID),
			Body:    text,
		}, domain.MessageFields{To: t.Holder, From: author, Interrupt: true})
		return err
	case domain.StatusOpen:
		return nil // the comment is in the prompt when it is claimed
	}
	if now.Sub(t.ClosedAt) > window {
		return nil
	}
	if t.Kind == domain.KindStep && t.ParentID != "" {
		// A finished run stays finished; its step keeps the comment and
		// the operator decides (run resume).
		if run, err := c.store.Get(ctx, t.ParentID); err != nil || run.Status == domain.StatusClosed {
			return nil
		}
	}
	return c.resumeFollower(ctx, t, th)
}

// resumeFollower reopens a closed ticket for a human comment and, when
// the session that last held it is still open, assigns it there so the
// same conversation continues.
func (c *Controller) resumeFollower(ctx context.Context, t domain.Ticket, th threads.Thread) error {
	last := store.LastClaimant(ctx, c.store, t.ID)
	if _, err := store.Reopen(ctx, c.store, "controller", t.ID); err != nil {
		return err
	}
	c.log.InfoContext(ctx, "subscriptions: resumed ticket", "ticket", t.ID, "thread", th.Key(), "session", last)
	if last == "" {
		return nil
	}
	if _, err := c.openSessionTicket(ctx, last); err != nil {
		return nil
	}
	if _, err := c.store.Update(ctx, "controller", t.ID, store.Update{Holder: &last}); err != nil {
		c.log.WarnContext(ctx, "subscriptions: assign", "ticket", t.ID, "session", last, "err", err)
	}
	return nil
}

// subscribe adds a thread to a ticket's meta.subscribe (session or admin).
func (c *Controller) subscribe(ctx context.Context, sc scope, p rpc.SubscribeParams) (any, error) {
	if !config.RepoPattern.MatchString(p.Repo) || p.Number <= 0 {
		return nil, fmt.Errorf("%w: thread must be owner/name and a positive number", domain.ErrInvalid)
	}
	t, err := c.currentTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	th := threads.Thread{Repo: p.Repo, Number: p.Number, PR: p.PR, Seen: c.now()}
	key := th.Key()
	matches := func(x threads.Thread) bool { return x.Key() == key }
	sm, _ := threads.DecodeMeta(t.Meta)
	if slices.ContainsFunc(sm.Threads, matches) {
		return t, nil
	}
	f := &threads.Follower{T: t, Threads: append(sm.Threads, th)}
	c.threadEngine().Save(ctx, f)
	if !slices.ContainsFunc(f.Threads, matches) {
		return nil, fmt.Errorf("%w: %s changed, try again", domain.ErrConflict, t.ID)
	}
	return f.T, nil
}

// pumpSubscriptions polls on its own interval until the controller stops.
func (c *Controller) pumpSubscriptions() {
	src := c.threadSrc()
	for {
		every := threads.DefaultInterval
		if sub := c.config().Subscriptions; sub != nil {
			every = config.Duration(sub.Interval, threads.DefaultInterval)
			c.pollSubscriptions(c.ctx, src)
		}
		select {
		case <-c.ctx.Done():
			return
		case <-c.after(every):
		}
	}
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
