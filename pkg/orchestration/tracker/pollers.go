package tracker

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
)

// PumpPollers runs each ingest.pollers entry (#341) on its interval
// until the controller stops. It wakes at the shortest interval and polls
// the pollers that are due, so a config reload takes effect on the next
// wake without restarting goroutines.
func (s *Service) PumpPollers() {
	last := map[string]time.Time{}
	for {
		cfg := s.d.Config()
		wait := time.Minute
		now := s.d.Now()
		for _, pc := range cfg.Ingest.Pollers {
			every := pc.Interval.Or(config.DefaultPollInterval)
			wait = min(wait, every)
			if now.Sub(last[pc.Name]) < every {
				continue
			}
			last[pc.Name] = now
			s.pollOnce(s.d.Context(), cfg, pc)
		}
		select {
		case <-s.d.Context().Done():
			return
		case <-s.d.After(wait):
		}
	}
}

// pollOnce polls each repo of one poller; a repo's error is logged and
// does not stop the others.
func (s *Service) pollOnce(ctx context.Context, cfg *config.Config, pc config.IngestPoller) {
	p := &ingest.Poller{
		Name: pc.Name, Events: pc.EventSet(), Store: s.d.Store(), Now: s.d.Now,
		Client: func(repo string) (*github.Client, error) {
			return s.GitHubOrHost(cfg, pc.Identity, repo), nil
		},
	}
	for _, repo := range pc.Repos {
		res, err := p.Poll(ctx, repo)
		s.d.Queue().Appended(res.New)
		if err != nil {
			if ctx.Err() == nil {
				s.d.Log().WarnContext(ctx, "ingest poller", "poller", pc.Name, "repo", repo, "err", err)
			}
			continue
		}
		if res.Fresh > 0 {
			s.d.Log().InfoContext(ctx, "ingest poller", "poller", pc.Name, "repo", repo, "items", res.Items, "fresh", res.Fresh)
		}
	}
}
