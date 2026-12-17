package tracker

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type threadsHost struct{ engineHost }

func (h threadsHost) GitHub(repo string) *github.Client {
	return h.s.GitHubOrHost(h.Config(), "", repo)
}

func (h threadsHost) LinearDo(ctx context.Context, name string, fn func(context.Context, *linear.Client) error) error {
	return h.s.Linear.Do(ctx, name, fn)
}

func (h threadsHost) Login(ctx context.Context, name string, id config.Identity) (string, error) {
	return h.s.d.Credentials.Login(ctx, name, id)
}

// ThreadSource is the comment source: the test fake, else a provider
// registry with GitHub, Linear, and any extra registered issue trackers.
func (s *Service) ThreadSource() threads.Source {
	if s.d.ThreadSource != nil {
		if src := s.d.ThreadSource(); src != nil {
			return src
		}
	}
	reg := s.Threads.DefaultRegistry()
	for _, name := range s.trackers.Names() {
		if _, exists := reg[name]; exists {
			continue
		}
		if tr, ok := s.trackers.Get(name); ok {
			reg[name] = threads.TrackerSource{Tracker: tr}
		}
	}
	return reg
}

// PollSubscriptions runs one pass: register new threads, fetch new
// comments, deliver them.
func (s *Service) PollSubscriptions(ctx context.Context, src threads.Source) {
	s.pollThreads(ctx, src, "")
}

// pollSubscriptionThread runs one pass over the single thread th, for a
// webhook that says it changed (#300). Off when subscriptions are.
func (s *Service) pollSubscriptionThread(ctx context.Context, th threads.Thread) {
	s.pollThreads(ctx, s.ThreadSource(), th.Key())
}

// pollThreads is a pass over every followed thread, or only the one keyed
// only when it is set. It writes each new comment to the inbox (#442);
// delivery is the dispatcher's, from admitted rows only, so admission
// hooks see and may rewrite or refuse every comment first.
func (s *Service) pollThreads(ctx context.Context, src threads.Source, only string) {
	if s.Threads.Poll(ctx, src, only, s.d.InboxComment) {
		// Admit and dispatch now rather than on the pump's next wake.
		s.d.Ingest(ctx)
	}
}

// DeliverThread hands new human comments to the thread's owner.
func (s *Service) DeliverThread(ctx context.Context, th threads.Thread, cs []threads.Comment, fs []*threads.Follower, now time.Time, window time.Duration) error {
	o := threads.Owner(fs)
	t, err := s.d.Store().Get(ctx, o.T.ID)
	if err != nil {
		return err
	}
	cs = s.linearAnswers(ctx, th, cs)
	if len(cs) == 0 {
		return nil
	}
	text := threads.Text(th, cs)
	author := threads.DeliveryAuthor(th, cs)
	if _, err := store.AddComment(ctx, s.d.Store(), author, t.ID, text); err != nil {
		return err
	}
	switch t.Status {
	case domain.StatusInProgress:
		// The working session gets it now: interrupt, deliver, then the
		// held ticket is prompted again (runner.work).
		_, err := s.d.NotifySession(ctx, "controller", store.NewTicket{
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
		if run, err := s.d.Store().Get(ctx, t.ParentID); err != nil || run.Status == domain.StatusClosed {
			return nil
		}
	}
	return s.resumeFollower(ctx, t, th)
}

// resumeFollower reopens a closed ticket for a human comment and, when
// the session that last held it is still open, assigns it there so the
// same conversation continues.
func (s *Service) resumeFollower(ctx context.Context, t domain.Ticket, th threads.Thread) error {
	last := store.LastClaimant(ctx, s.d.Store(), t.ID)
	if _, err := store.Reopen(ctx, s.d.Store(), "controller", t.ID); err != nil {
		return err
	}
	s.d.Log().InfoContext(ctx, "subscriptions: resumed ticket", "ticket", t.ID, "thread", th.Key(), "session", last)
	if last == "" {
		return nil
	}
	if _, err := s.d.OpenSession(ctx, last); err != nil {
		return nil
	}
	if _, err := s.d.Store().Update(ctx, "controller", t.ID, store.Update{Holder: &last}); err != nil {
		s.d.Log().WarnContext(ctx, "subscriptions: assign", "ticket", t.ID, "session", last, "err", err)
	}
	return nil
}

// Subscribe adds a thread to a ticket's meta.subscribe (session or admin).
func (s *Service) Subscribe(ctx context.Context, p rpc.SubscribeParams, current func(context.Context, string) (domain.Ticket, error)) (any, error) {
	if !config.RepoPattern.MatchString(p.Repo) || p.Number <= 0 {
		return nil, fmt.Errorf("%w: thread must be owner/name and a positive number", domain.ErrInvalid)
	}
	t, err := current(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	th := threads.Thread{Repo: p.Repo, Number: p.Number, PR: p.PR, Seen: s.d.Now()}
	key := th.Key()
	matches := func(x threads.Thread) bool { return x.Key() == key }
	sm, _ := threads.DecodeMeta(t.Meta)
	if slices.ContainsFunc(sm.Threads, matches) {
		return t, nil
	}
	f := &threads.Follower{T: t, Threads: append(sm.Threads, th)}
	s.Threads.Save(ctx, f)
	if !slices.ContainsFunc(f.Threads, matches) {
		return nil, fmt.Errorf("%w: %s changed, try again", domain.ErrConflict, t.ID)
	}
	return f.T, nil
}

// PumpSubscriptions polls on its own interval until the controller stops.
func (s *Service) PumpSubscriptions() {
	src := s.ThreadSource()
	for {
		every := threads.DefaultInterval
		if sub := s.d.Config().Subscriptions; sub != nil {
			every = config.Duration(sub.Interval, threads.DefaultInterval)
			s.PollSubscriptions(s.d.Context(), src)
		}
		select {
		case <-s.d.Context().Done():
			return
		case <-s.d.After(every):
		}
	}
}
