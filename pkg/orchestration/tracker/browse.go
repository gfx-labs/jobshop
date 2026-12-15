package tracker

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/browse"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type browseHost struct{ trackerClients }

// GitHub is the covering identity's client. A repo that no identity covers
// is an error, not the host's gh login: Desk shows the repos the service
// identity may read, and nothing the host happens to be logged in to.
func (h browseHost) GitHub(repo string) (*github.Client, error) {
	return h.s.GitHubForRepo(h.Config(), "", repo)
}

// BrowseShow appends local run links on the first page of provider detail.
func (s *Service) BrowseShow(ctx context.Context, p rpc.BrowseShowParams) (any, error) {
	d, err := s.Browse.Show(ctx, p)
	if err != nil {
		return nil, err
	}
	if p.Cursor == "" {
		d.Linked = append(d.Linked, s.BrowseRuns(ctx, d.Item, d.Linked)...)
	}
	return d, nil
}

// BrowseRuns resolves links against current ticket metadata, not the provider cache.
func (s *Service) BrowseRuns(ctx context.Context, it rpc.BrowseItem, linked []rpc.BrowseLinked) []rpc.BrowseLinked {
	links, err := s.activityLinks(ctx)
	if err != nil {
		s.d.Log().WarnContext(ctx, "browse: run links", "ref", it.Ref, "err", err)
		return nil
	}
	return browse.Runs(ctx, s.d.Store().Get, links, it, linked)
}

// BrowseChanged drops what Desk cached for the repos and teams the new
// activity items belong to. The feed polls every minute and takes webhook
// rows through the same inbox, so this is what makes an open view refresh
// without a poll of its own. The items are also what the activity event
// carries to Desk's live stream.
func (s *Service) BrowseChanged(items []rpc.ActivityItem) {
	if len(items) == 0 {
		return
	}
	seen := map[string]bool{}
	for _, it := range items {
		if it.Repo == "" || seen[it.Source+it.Repo] {
			continue
		}
		seen[it.Source+it.Repo] = true
		s.Browse.Invalidate(it.Source, it.Repo)
	}
}
