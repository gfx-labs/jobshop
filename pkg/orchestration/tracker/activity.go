package tracker

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type activityHost struct{ engineHost }

func (h activityHost) After(d time.Duration) <-chan time.Time { return h.s.d.After(d) }
func (h activityHost) Inbox(ctx context.Context, items []rpc.ActivityItem) {
	h.s.d.InboxActivity(ctx, items)
}

func (h activityHost) Ingest(ctx context.Context) { h.s.d.Ingest(ctx) }

// Admitted checks newly admitted merges for reverts. It runs before the
// cache is saved, as before the extraction.
func (h activityHost) Admitted(ctx context.Context, items []rpc.ActivityItem) {
	h.s.BrowseChanged(items)
	if rs, ok := h.s.ActivitySource().(github.PullSource); ok {
		h.s.checkReverts(ctx, rs, items)
	}
}

func (h activityHost) Changed(now time.Time) {
	h.s.d.Changed(now)
}

// Activity and browse share team selection, but only activity may fall
// back to the host's GitHub login.
type trackerClients struct{ engineHost }

func (h trackerClients) Linear(team string) (*linear.Client, error) {
	return h.s.LinearForTeam(h.Config(), team)
}

type activityClients struct{ trackerClients }

func (a activityClients) GitHub(repo string) *github.Client {
	return a.s.GitHubOrHost(a.Config(), "", repo)
}

func (a activityClients) GitHubSelf(ctx context.Context, repo string) string {
	return a.s.Threads.Self(ctx, repo)
}

// ActivitySource is the configured activity source: the test fake, else
// the live APIs.
func (s *Service) ActivitySource() activity.Source {
	if src := s.d.ActivitySource(); src != nil {
		return src
	}
	clients := activityClients{trackerClients{engineHost{s}}}
	return &activity.Live{C: clients}
}

// Build links at read time so ticket and workflow edits are visible immediately.
func (s *Service) activityLinks(ctx context.Context) (map[string][]string, error) {
	all, err := s.d.Store().List(ctx, store.Filter{Limit: math.MaxInt32})
	if err != nil {
		return nil, err
	}
	return activity.Links(all, s.d.Config()), nil
}

// ActivityList lists configured sources even before the first poll.
func (s *Service) ActivityList(ctx context.Context, p rpc.ActivityListParams) (any, error) {
	if !activity.ValidBots(p.Bots) {
		return nil, fmt.Errorf("%w: bots must be humans, bots or all", domain.ErrInvalid)
	}
	cfg := s.d.Config()
	res := rpc.ActivityListResult{Items: []rpc.ActivityItem{}, Sources: []string{}}
	for _, r := range cfg.ActivityRepos() {
		res.Sources = append(res.Sources, rpc.ActivityGitHub+":"+r)
	}
	for _, t := range cfg.ActivityTeams() {
		res.Sources = append(res.Sources, rpc.ActivityLinear+":"+t)
	}
	if cfg.Activity == nil {
		return res, nil
	}
	if !s.Activity.Loaded() {
		return res, nil // nothing polled yet
	}
	links, err := s.activityLinks(ctx)
	if err != nil {
		return nil, err
	}
	res.Items = s.Activity.List(p, links, s.d.Now())
	return res, nil
}
