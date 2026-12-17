package ticketservice

import (
	"context"
	"fmt"
	"sort"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// PumpReconcile runs the GitHub App delivery reconcile (#335) every
// ingest.github_reconcile until the controller stops. Each pass covers
// deliveries since the previous pass (the first looks back one
// interval), so a delivery that failed while the controller was down
// for less than that is still found.
func (s *Service) PumpReconcile(ctx context.Context) {
	for {
		every := s.Config().Ingest.GitHubReconcile.OrOff(config.DefaultGitHubReconcile)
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

// Reasons a ticket is orphaned (the gauge's reason label).
const (
	orphanNoPool      = "no_pool"
	orphanUnknownPool = "unknown_pool"
)

// Orphaned returns open, unclaimed tickets that no configured pool will
// claim: their pool is empty or not in the loaded config. A disabled
// pool's tickets wait for it to be enabled again, so they are not
// orphans (JOB-24).
func (s *Service) Orphaned(ctx context.Context, cfg *config.Config, project string, limit int) ([]domain.Ticket, error) {
	pools := make([]string, 0, len(cfg.Pools)+len(cfg.Disabled.Pools))
	for name := range cfg.Pools {
		pools = append(pools, name)
	}
	pools = append(pools, cfg.Disabled.Pools...)
	sort.Strings(pools)
	ts, err := s.Store.List(ctx, store.Filter{
		Project: project, Kinds: domain.ClaimableKinds, Status: domain.StatusOpen, Unheld: true,
		PoolNotIn: pools, Limit: limit,
	})
	if err != nil {
		return nil, err
	}
	// Command and http steps have no pool on purpose: the controller
	// runs them (#396).
	out := ts[:0]
	for _, t := range ts {
		if f, err := domain.DecodeFields[domain.StepFields](t); t.Kind == domain.KindStep && err == nil && f.Auto() {
			continue
		}
		out = append(out, t)
	}
	return out, nil
}

func orphanReason(t domain.Ticket) string {
	if t.Pool == "" {
		return orphanNoPool
	}
	return orphanUnknownPool
}

// StaleAttention lists orphaned tickets older than attention.orphan_age
// (#495): ad-hoc tickets nobody will claim otherwise sit in ready forever.
// The title carries the command that closes one.
func (s *Service) StaleAttention(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	age := cfg.Attention.OrphanAge.OrOff(config.DefaultOrphanAge)
	if age == 0 {
		return nil, nil
	}
	ts, err := s.Orphaned(ctx, cfg, "", 0)
	if err != nil {
		return nil, err
	}
	now := s.Clock.Now()
	var out []rpc.AttentionItem
	for _, t := range ts {
		if now.Sub(t.CreatedAt) < age {
			continue
		}
		it := attention.TicketItem(rpc.AttentionStale, t)
		it.Title = fmt.Sprintf("%s: no claimable pool (%s) for %s; if fixed: jobshop close %s -r cancelled",
			t.Title, orphanReason(t), now.Sub(t.CreatedAt).Truncate(time.Hour), t.ID)
		out = append(out, it)
	}
	return out, nil
}

// ReportOrphans runs each tick and after a reload. It warns once per
// ticket and reason, so a stuck ticket does not log every tick, and sets
// the jobshop.tickets.orphaned gauge.
func (s *Service) ReportOrphans(ctx context.Context, cfg *config.Config) {
	ts, err := s.Orphaned(ctx, cfg, "", 0)
	if err != nil {
		if ctx.Err() == nil {
			s.Log.ErrorContext(ctx, "orphaned tickets", "err", err)
		}
		return
	}
	counts := map[string]int64{orphanNoPool: 0, orphanUnknownPool: 0}
	seen := map[string]string{}
	s.orphanMu.Lock()
	for _, t := range ts {
		r := orphanReason(t)
		counts[r]++
		seen[t.ID] = r
		if s.orphanWarned[t.ID] != r {
			s.Log.WarnContext(ctx, "ticket has no claimable pool", "ticket", t.ID, "project", t.Project,
				"pool", t.Pool, "reason", r)
		}
	}
	// Dropping fixed tickets means a ticket that becomes orphaned again
	// warns again.
	s.orphanWarned = seen
	s.orphanMu.Unlock()
	for r, n := range counts {
		s.Metrics.Orphaned.Record(ctx, n, metric.WithAttributes(telemetry.AttrReason.String(r)))
	}
}
