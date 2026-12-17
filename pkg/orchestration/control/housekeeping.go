package control

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// housekeepingSchedule serializes housekeeping passes and tracks each step's
// last attempt. Its zero value is ready to use. Call the Due methods only
// inside Run.
type housekeepingSchedule struct {
	mu           sync.Mutex
	inbox        time.Time
	writeKeys    time.Time
	syncJournals time.Time
	artifacts    time.Time
	learnings    time.Time
	store        time.Time
}

// pumpHousekeeping checks for due work at startup and every minute until shutdown.
func pumpHousekeeping(ctx context.Context, clk clock.Clock, run func()) {
	tick := clk.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		run()
		select {
		case <-ctx.Done():
			return
		case <-tick.C():
		}
	}
}

// Run keeps the whole pass, including its writes, from overlapping another.
func (s *housekeepingSchedule) Run(ctx context.Context, pass func()) {
	if ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	pass()
}

// Count attempts, not successes, so a failing step doesn't run every pass.
func due(last *time.Time, now time.Time, every time.Duration) bool {
	if now.Sub(*last) < every {
		return false
	}
	*last = now
	return true
}

// InboxDue reserves the next inbox prune.
func (s *housekeepingSchedule) InboxDue(now time.Time) bool { return due(&s.inbox, now, time.Hour) }

// WriteKeysDue reserves the next write-key prune.
func (s *housekeepingSchedule) WriteKeysDue(now time.Time) bool {
	return due(&s.writeKeys, now, 10*time.Minute)
}

// SyncDue reserves the next handler journal prune.
func (s *housekeepingSchedule) SyncDue(now time.Time) bool {
	return due(&s.syncJournals, now, time.Hour)
}

// ArtifactsDue reserves the next attachment prune.
func (s *housekeepingSchedule) ArtifactsDue(now time.Time) bool {
	return due(&s.artifacts, now, time.Hour)
}

// LearningsDue reserves the next learning expiry pass.
func (s *housekeepingSchedule) LearningsDue(now time.Time) bool {
	return due(&s.learnings, now, time.Hour)
}

// StoreDue skips the first pass because opening the store just refreshed
// planner statistics (JOB-191).
func (s *housekeepingSchedule) StoreDue(now time.Time) bool {
	if s.store.IsZero() {
		s.store = now
		return false
	}
	return due(&s.store, now, 6*time.Hour)
}

// housekeeping runs apart from the supervisor tick so a slow prune cannot
// delay lease sweeps or scaling (JOB-197).
func (c *Controller) housekeeping() {
	c.cleanup.Run(c.ctx, func() {
		ctx, span := c.rootSpan(c.ctx, "housekeeping")
		defer span.End()
		cfg := c.config()
		c.hkStep(ctx, cfg, "scan_sessions", func(ctx context.Context, _ *config.Config) { c.scanSessions(ctx) })
		c.hkStep(ctx, cfg, "prune_sessions", c.pruneSessions)
		c.hkStep(ctx, cfg, "prune_inbox", c.pruneInbox)
		c.hkStep(ctx, cfg, "prune_write_keys", c.pruneWriteKeys)
		c.hkStep(ctx, cfg, "prune_sync", c.pruneSync)
		c.hkStep(ctx, cfg, "prune_artifacts", c.pruneArtifacts)
		c.hkStep(ctx, cfg, "expire_learnings", c.expireLearnings)
		c.hkStep(ctx, cfg, "compress_journals", c.maybeCompressJournals)
		c.hkStep(ctx, cfg, "maintain_store", c.maintainStore)
	})
}

// hkStep runs one housekeeping step under a span and records its
// duration as jobshop.housekeeping.duration{step}. It is not a tick step:
// the tick's step histogram and status carry the pass only.
func (c *Controller) hkStep(ctx context.Context, cfg *config.Config, name string, fn passStepFn) {
	ctx, span := telemetry.StartSpan(ctx, "housekeeping "+name, attribute.String("jobshop.housekeeping.step", name))
	defer span.End()
	start := time.Now()
	defer c.metrics.SinceHousekeeping(ctx, name, start)
	// A slow tick lists the steps that ran during it (JOB-212).
	if c.probe != nil {
		done := c.probe.HouseStart(name, start)
		defer func() { done(time.Now()) }()
	}
	fn(ctx, cfg)
}

// pruneInbox deletes terminal inbox items older than ingest.retention.
func (c *Controller) pruneInbox(ctx context.Context, cfg *config.Config) {
	now := c.now()
	if !c.cleanup.InboxDue(now) {
		return
	}
	n, err := ingest.InboxPrune(ctx, c.store, now.Add(-cfg.Ingest.Retention.Or(config.DefaultInboxRetention)))
	c.logPrune(ctx, "inbox prune", "inbox pruned", "items", n, err)
}

// pruneWriteKeys deletes write keys older than write_keys.retention,
// done or pending (#415). A pending key's retry then checks the remote
// key or marker instead of the local row.
func (c *Controller) pruneWriteKeys(ctx context.Context, cfg *config.Config) {
	now := c.now()
	if !c.cleanup.WriteKeysDue(now) {
		return
	}
	n, err := writekey.Prune(ctx, c.store, now.Add(-cfg.WriteKeys.Retention.Or(config.DefaultWriteKeyRetention)))
	c.logPrune(ctx, "write key prune", "write keys pruned", "keys", n, err)
}

// maintainStore refreshes the store's planner statistics (JOB-191).
func (c *Controller) maintainStore(ctx context.Context, _ *config.Config) {
	if !c.cleanup.StoreDue(c.now()) {
		return
	}
	if err := c.store.Maintain(ctx); err != nil && ctx.Err() == nil {
		c.log.ErrorContext(ctx, "store maintenance", "err", err)
	}
}

// logPrune reports changes and non-cancellation errors from a prune.
func (c *Controller) logPrune(ctx context.Context, failure, success, key string, n int64, err error) {
	if err != nil {
		if ctx.Err() == nil {
			c.log.ErrorContext(ctx, failure, "err", err)
		}
	} else if n > 0 {
		c.log.InfoContext(ctx, success, key, n)
	}
}
