package control

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Activity feed (#255, JOB-149). The cache, poll loop, listing filters
// and GitHub/Linear readers are pkg/orchestration/activity. This file is the
// controller side: the RPC grant, the ticket and run links computed from
// the store when listing (so they follow meta changes), the inbox and
// ingest admission new items pass through, revert detection, and the
// identity-scoped clients the readers use.

// activitySvc is the activity service, made on first use so controllers
// built without Run get one too.
func (c *Controller) activitySvc() *activity.Service {
	c.activityOnce.Do(func() { c.activity = activity.New(activityHost{c}, c.log, c.root.Dir) })
	return c.activity
}

// activityHost is the controller as activity.Host.
type activityHost struct{ c *Controller }

func (h activityHost) Config() *config.Config                 { return h.c.config() }
func (h activityHost) Now() time.Time                         { return h.c.now() }
func (h activityHost) After(d time.Duration) <-chan time.Time { return h.c.after(d) }

func (h activityHost) Inbox(ctx context.Context, items []rpc.ActivityItem) {
	h.c.inboxActivity(ctx, items)
}

func (h activityHost) Ingest(ctx context.Context) { h.c.ingestPass(ctx) }

// Admitted checks newly admitted merges for reverts. It runs before the
// cache is saved, as before the extraction.
func (h activityHost) Admitted(ctx context.Context, items []rpc.ActivityItem) {
	h.c.browseChanged(items)
	if rs, ok := h.c.activitySource().(github.PullSource); ok {
		h.c.checkReverts(ctx, rs, items)
	}
}

func (h activityHost) Changed(now time.Time) {
	if h.c.events != nil {
		h.c.events.publish([]rpc.Event{{Kind: rpc.EventKindActivity, Time: now}})
	}
}

// Activity and browse share team selection, but only activity may fall
// back to the host's GitHub login.
type trackerClients struct{ c *Controller }

func (h trackerClients) Config() *config.Config { return h.c.config() }
func (h trackerClients) Now() time.Time         { return h.c.now() }
func (h trackerClients) Linear(team string) (*linear.Client, error) {
	return h.c.linearForTeam(h.Config(), team)
}

type activityClients struct{ trackerClients }

func (a activityClients) GitHub(repo string) *github.Client {
	return a.c.githubOrHost(a.Config(), "", repo)
}

func (a activityClients) GitHubSelf(ctx context.Context, repo string) string {
	return a.c.threadEngine().Self(ctx, repo)
}

// activitySource is the configured activity source: the test fake, else
// the live APIs.
func (c *Controller) activitySource() activity.Source {
	if c.activitySrc != nil {
		return c.activitySrc
	}
	clients := activityClients{trackerClients{c}}
	return &activity.Live{C: clients}
}

// truncate bounds feed text to what the feed stores.
func truncate(s string) string { return activity.Truncate(s) }

// addActivity appends one controller-made item (a recorded `jobshop gh`
// call, a redaction) to the feed, if one is configured.
func (c *Controller) addActivity(it rpc.ActivityItem) { c.activitySvc().Record(it) }

// Build links at read time so ticket and workflow edits are visible immediately.
func (c *Controller) activityLinks(ctx context.Context) (map[string][]string, error) {
	all, err := c.store.List(ctx, store.Filter{Limit: math.MaxInt32})
	if err != nil {
		return nil, err
	}
	return activity.Links(all, c.config()), nil
}

func (c *Controller) activityList(ctx context.Context, sc scope, p rpc.ActivityListParams) (any, error) {
	if err := c.requireGrant(sc, "activity", "activity list"); err != nil {
		return nil, err
	}
	if !activity.ValidBots(p.Bots) {
		return nil, fmt.Errorf("%w: bots must be humans, bots or all", domain.ErrInvalid)
	}
	cfg := c.config()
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
	if !c.activitySvc().Loaded() {
		return res, nil // nothing polled yet
	}
	links, err := c.activityLinks(ctx)
	if err != nil {
		return nil, err
	}
	res.Items = c.activitySvc().List(p, links, c.now())
	return res, nil
}
