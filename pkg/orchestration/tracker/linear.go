package tracker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// SignalLinearIssues is the linear_issue_no_run scan signal.
func (s *Service) SignalLinearIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]triggers.Finding, error) {
	found, pending, err := s.Linear.Signal(ctx, cfg, sig)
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

// LinearIntake is linear.intake (JOB-121): the states the
// linear_issue_no_run signals for p.Team take, so `linear create` can say
// when a new issue lands outside them. Open to every caller: it reads
// config only, and sessions are the ones creating issues.
func (s *Service) LinearIntake(p rpc.LinearIntakeParams) (any, error) {
	team := strings.TrimSpace(p.Team)
	if team == "" {
		return nil, fmt.Errorf("%w: linear.intake needs a team", domain.ErrInvalid)
	}
	watched, states := linearsvc.IntakeStates(s.d.Config(), team)
	return rpc.LinearIntakeResult{Watched: watched, States: states}, nil
}

// LinearTeams is linear.teams (JOB-201): the Linear teams of the host's
// identities, so a CLI call without --team can default it. Team keys only,
// no credentials; the token call still checks the caller may use the team.
func (s *Service) LinearTeams() rpc.LinearTeamsResult {
	teams := s.d.Config().ActivityTeams()
	if teams == nil {
		teams = []string{}
	}
	return rpc.LinearTeamsResult{Teams: teams}
}

// linearAnswers takes replies to open questions' ask comments out of cs
// and answers those questions with them; the rest is returned for normal
// delivery. A failed answer leaves the reply in cs so it is not lost.
func (s *Service) linearAnswers(ctx context.Context, th threads.Thread, cs []threads.Comment) []threads.Comment {
	if th.Linear == "" {
		return cs
	}
	replies := make([]linearsvc.Reply, len(cs))
	for i, cm := range cs {
		replies[i] = linearsvc.Reply{Parent: cm.Parent, Body: cm.Body, Author: threads.LinearAuthorPrefix + cm.Author}
	}
	taken := s.Linear.Answers(ctx, th.Linear, replies)
	var rest []threads.Comment
	for i, cm := range cs {
		if !taken[i] {
			rest = append(rest, cm)
		}
	}
	return rest
}

// linearHost connects Linear to the shared clients, inbox and subscriptions.
type linearHost struct{ engineHost }

func (h linearHost) Context() context.Context { return h.s.d.Context() }
func (h linearHost) Go(fn func())             { h.s.d.Go(fn) }
func (h linearHost) CanMint() bool            { return h.s.d.Credentials.CanMint() }

func (h linearHost) Client(name string) *linear.Client {
	return h.s.LinearFor(h.Config(), name)
}

func (h linearHost) ClientIn(cfg *config.Config, key string) (*linear.Client, error) {
	return h.s.LinearClientIn(cfg, key)
}

func (h linearHost) OffGo(key, poller string, timeout time.Duration, fn func(ctx context.Context)) bool {
	return h.s.d.OffCalls().Go(key, poller, timeout, false, func(ctx context.Context) any {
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
	return h.Store().List(ctx, f)
}

func (h linearHost) Get(ctx context.Context, id string) (domain.Ticket, error) {
	return h.Store().Get(ctx, id)
}

func (h linearHost) OpenNeedsHuman(ctx context.Context, kind domain.Kind) ([]domain.Ticket, error) {
	return h.Store().List(ctx, store.Filter{Kind: kind, Status: domain.StatusOpen, Label: triggers.NeedsHumanLabel, Limit: 200})
}

func (h linearHost) IsQuestion(t domain.Ticket) bool {
	_, ok := question.Of(t)
	return ok
}

func (h linearHost) IsEscalation(t domain.Ticket) bool {
	return domain.MetaString(t.Meta, domain.MetaRun, "escalation") != ""
}

func (h linearHost) Comment(ctx context.Context, id, text string) error {
	_, err := store.AddComment(ctx, h.Store(), "controller", id, text)
	return err
}

func (h linearHost) Keys(project string) linear.KeyStore {
	return storeKeys{store: h.Store(), project: project}
}

func (h linearHost) AnswerQuestion(ctx context.Context, id, text, from string) error {
	return h.s.d.Answer(ctx, rpc.AnswerParams{ID: id, Text: text, From: from})
}

func (h linearHost) IngestSecret(e config.IngestEndpoint) (ingest.Secret, error) {
	return ingest.SecretFor(h.s.d.Root, h.Config())(e)
}

func (h linearHost) Spool(ctx context.Context) (*ingest.Spool, error) {
	return h.s.d.Queue().Spool(ctx)
}

func (h linearHost) WakeDrain() { h.s.d.Queue().WakeDrain() }

func (h linearHost) RunTriggers(ctx context.Context) { h.s.d.RunTriggers(ctx) }
func (h linearHost) PollThread(ctx context.Context, issue string) {
	h.s.pollSubscriptionThread(ctx, threads.Thread{Linear: issue})
}

// SetMeta replaces meta[pack] on id, conditional on the revision read.
func (h linearHost) SetMeta(ctx context.Context, id, pack string, v any) error {
	_, err := h.s.d.SetPackMeta(ctx, "controller", id, pack, v)
	return err
}

// storeKeys is linear.KeyStore on the store, named like a session's keys
// of the ticket's project.
type storeKeys struct {
	store   writekey.Store
	project string
}

func (k storeKeys) Claim(ctx context.Context, key, op string) (string, bool, bool, error) {
	w, err := writekey.Claim(ctx, k.store, WriteKeyName(k.project, key), op, "controller")
	if err != nil {
		return "", false, false, err
	}
	return w.Result, w.Done, !w.Done && !w.New, nil
}

func (k storeKeys) Finish(ctx context.Context, key, result string) (string, error) {
	w, err := writekey.Finish(ctx, k.store, WriteKeyName(k.project, key), result)
	if err != nil {
		return "", err
	}
	return w.Result, nil
}

// GitHubIssueOpen reads a GitHub issue's state as the identity covering
// its repo.
func (h linearHost) GitHubIssueOpen(ctx context.Context, cfg *config.Config, d linear.GitHubDep) (bool, error) {
	if open := h.s.d.IssueOpen; open != nil {
		return open(ctx, d)
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var v struct {
		State string `json:"state"`
	}
	if err := h.s.GitHubOrHost(cfg, "", d.Repo).Get(ctx, fmt.Sprintf("/repos/%s/issues/%d", d.Repo, d.Number), &v); err != nil {
		return false, err
	}
	return v.State == "open", nil
}

// LinearClientIn selects a client for the issue key under the pass config.
func (s *Service) LinearClientIn(cfg *config.Config, key string) (*linear.Client, error) {
	team, ok := linear.Team(key)
	if !ok {
		return nil, fmt.Errorf("bad Linear issue key %q", key)
	}
	return s.LinearForTeam(cfg, team)
}

// WriteKeyName scopes tracker writes consistently for sessions and the controller.
func WriteKeyName(p, key string) string {
	if p == "" {
		p = "admin"
	}
	return p + "/" + strings.TrimSpace(key)
}
