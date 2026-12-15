package ticketservice

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
)

// PumpReconcile runs the GitHub App delivery reconcile (#335) every
// ingest.github_reconcile until the controller stops. Each pass covers
// deliveries since the previous pass (the first looks back one
// interval), so a delivery that failed while the controller was down
// for less than that is still found.
func (s *Service) PumpReconcile(ctx context.Context) {
	for {
		every := s.Config().Ingest.ReconcileEvery()
		if every > 0 {
			s.reconcileOnce(ctx, every)
		} else {
			every = time.Minute // re-read the config
		}
		select {
		case <-ctx.Done():
			return
		case <-s.Clock.After(every):
		}
	}
}

// reconcileOnce runs one pass for every github-app identity.
func (s *Service) reconcileOnce(ctx context.Context, every time.Duration) {
	now := s.Clock.Now()
	since := s.reconcileAt
	if since.IsZero() {
		since = now.Add(-every)
	}
	cfg := s.Config()
	ok := true
	for _, name := range cfg.IdentityNames() {
		id := cfg.Identities[name]
		if id.Kind != config.IdentityGitHubApp {
			continue
		}
		r := &ingest.Reconcile{Client: s.GitHubApp(id)}
		res, err := r.Pass(ctx, since)
		if err != nil {
			ok = false
			if ctx.Err() == nil {
				s.Log.WarnContext(ctx, "github reconcile", "identity", name, "err", err)
			}
			continue
		}
		if res.Failed > 0 {
			s.Log.InfoContext(ctx, "github reconcile", "identity", name, "failed", res.Failed, "redelivered", res.Redelivered)
		}
	}
	// A failed pass keeps the old cutoff, so the next pass retries it.
	if ok {
		s.reconcileAt = now
	}
}
