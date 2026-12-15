package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/browse"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Desk's read-only Linear and GitHub views (JOB-163, pkg/orchestration/browse). The
// service reads through the identities the controller already holds and only
// for the teams and repos it is configured for. This file is the controller
// side: the grant, the clients, the Jobshop runs that name an item, and the
// revision that tells Desk's live stream the providers moved.

// grantBrowse lets a pool's sessions read through browse.*. Desk and the
// admin socket do not need it.
const grantBrowse = "browse"

// browseService is the browse service, made on first use.
func (c *Controller) browseService() *browse.Service {
	c.browseOnce.Do(func() { c.browse = browse.New(browseHost{trackerClients{c}}, c.log) })
	return c.browse
}

// browseHost is the controller as browse.Host.
type browseHost struct{ trackerClients }

// GitHub is the covering identity's client. A repo that no identity covers
// is an error, not the host's gh login: Desk shows the repos the service
// identity may read, and nothing the host happens to be logged in to.
func (h browseHost) GitHub(repo string) (*github.Client, error) {
	return h.c.githubForRepo(h.Config(), "", repo)
}

func (c *Controller) browseScope(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, grantBrowse, "browse scope"); err != nil {
		return nil, err
	}
	return c.browseService().Scope(), nil
}

func (c *Controller) browseList(ctx context.Context, sc scope, p rpc.BrowseListParams) (any, error) {
	if err := c.requireGrant(sc, grantBrowse, "browse list"); err != nil {
		return nil, err
	}
	res, err := c.browseService().List(ctx, p)
	if err != nil {
		return nil, err
	}
	return res, nil
}

func (c *Controller) browseShow(ctx context.Context, sc scope, p rpc.BrowseShowParams) (any, error) {
	if err := c.requireGrant(sc, grantBrowse, "browse show"); err != nil {
		return nil, err
	}
	d, err := c.browseService().Show(ctx, p)
	if err != nil {
		return nil, err
	}
	if p.Cursor == "" {
		d.Linked = append(d.Linked, c.browseRuns(ctx, d.Item, d.Linked)...)
	}
	return d, nil
}

func (c *Controller) browseCatalog(ctx context.Context, sc scope, p rpc.BrowseCatalogParams) (any, error) {
	if err := c.requireGrant(sc, grantBrowse, "browse catalog"); err != nil {
		return nil, err
	}
	return c.browseService().Catalog(ctx, p)
}

func (c *Controller) browseRuns(ctx context.Context, it rpc.BrowseItem, linked []rpc.BrowseLinked) []rpc.BrowseLinked {
	links, err := c.activityLinks(ctx)
	if err != nil {
		c.log.WarnContext(ctx, "browse: run links", "ref", it.Ref, "err", err)
		return nil
	}
	return browse.Runs(ctx, c.store.Get, links, it, linked)
}

// browseChanged drops what Desk cached for the repos and teams the new
// activity items belong to. The feed polls every minute and takes webhook
// rows through the same inbox, so this is what makes an open view refresh
// without a poll of its own. The items are also what the activity event
// carries to Desk's live stream.
func (c *Controller) browseChanged(items []rpc.ActivityItem) {
	if len(items) == 0 {
		return
	}
	seen := map[string]bool{}
	for _, it := range items {
		if it.Repo == "" || seen[it.Source+it.Repo] {
			continue
		}
		seen[it.Source+it.Repo] = true
		c.browseService().Invalidate(it.Source, it.Repo)
	}
}
