package runtime

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Schedule serializes housekeeping passes and tracks each step's last attempt.
// Its zero value is ready to use. Call the Due methods only inside Run.
type Schedule struct {
	mu           sync.Mutex
	inbox        time.Time
	writeKeys    time.Time
	syncJournals time.Time
	artifacts    time.Time
	learnings    time.Time
	store        time.Time
}

// PumpHousekeeping checks for due work at startup and every minute until shutdown.
func PumpHousekeeping(ctx context.Context, clk clock.Clock, run func()) {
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
func (s *Schedule) Run(ctx context.Context, pass func()) {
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
func (s *Schedule) InboxDue(now time.Time) bool { return due(&s.inbox, now, time.Hour) }

// WriteKeysDue reserves the next write-key prune.
func (s *Schedule) WriteKeysDue(now time.Time) bool { return due(&s.writeKeys, now, 10*time.Minute) }

// SyncDue reserves the next handler journal prune.
func (s *Schedule) SyncDue(now time.Time) bool { return due(&s.syncJournals, now, time.Hour) }

// ArtifactsDue reserves the next attachment prune.
func (s *Schedule) ArtifactsDue(now time.Time) bool { return due(&s.artifacts, now, time.Hour) }

// LearningsDue reserves the next learning expiry pass.
func (s *Schedule) LearningsDue(now time.Time) bool { return due(&s.learnings, now, time.Hour) }

// StoreDue skips the first pass because opening the store just refreshed
// planner statistics (JOB-191).
func (s *Schedule) StoreDue(now time.Time) bool {
	if s.store.IsZero() {
		s.store = now
		return false
	}
	return due(&s.store, now, 6*time.Hour)
}

// Housekeeping runs apart from the supervisor tick so a slow prune cannot
// delay lease sweeps or scaling (JOB-197).
type Housekeeping struct {
	Tracing
	Schedule                   *Schedule
	Now                        func() time.Time
	Config                     func() *config.Config
	ScanSessions               func(context.Context)
	PruneSessions              Step
	PruneSync                  Step
	PruneArtifacts             Step
	ExpireLearnings            Step
	CompressJournals           Step
	PruneInbox, PruneWriteKeys func(context.Context, time.Time) (int64, error)
	Maintain                   func(context.Context) error
}

// Run serializes all cleanup tasks, including explicit pass requests.
func (c *Housekeeping) Run(ctx context.Context) {
	c.Schedule.Run(ctx, func() {
		ctx, span := c.RootSpan(ctx, "housekeeping")
		defer span.End()
		cfg := c.Config()
		c.hkStep(ctx, cfg, "scan_sessions", func(ctx context.Context, _ *config.Config) { c.ScanSessions(ctx) })
		c.hkStep(ctx, cfg, "prune_sessions", c.PruneSessions)
		c.hkStep(ctx, cfg, "prune_inbox", c.pruneInbox)
		c.hkStep(ctx, cfg, "prune_write_keys", c.pruneWriteKeys)
		c.hkStep(ctx, cfg, "prune_sync", c.PruneSync)
		c.hkStep(ctx, cfg, "prune_artifacts", c.PruneArtifacts)
		c.hkStep(ctx, cfg, "expire_learnings", c.ExpireLearnings)
		c.hkStep(ctx, cfg, "compress_journals", c.CompressJournals)
		c.hkStep(ctx, cfg, "maintain_store", c.maintainStore)
	})
}

// hkStep runs one housekeeping step under a span and records its
// duration as jobshop.housekeeping.duration{step}. It is not a tick step:
// the tick's step histogram and status carry the pass only.
func (c *Housekeeping) hkStep(ctx context.Context, cfg *config.Config, name string, fn Step) {
	ctx, span := telemetry.StartSpan(ctx, "housekeeping "+name, attribute.String("jobshop.housekeeping.step", name))
	defer span.End()
	start := time.Now()
	defer c.Metrics.SinceHousekeeping(ctx, name, start)
	// A slow tick lists the steps that ran during it (JOB-212).
	if c.Probe != nil {
		done := c.Probe.HouseStart(name, start)
		defer func() { done(time.Now()) }()
	}
	fn(ctx, cfg)
}

// pruneInbox deletes terminal inbox items older than ingest.retention.
func (c *Housekeeping) pruneInbox(ctx context.Context, cfg *config.Config) {
	now := c.Now()
	if !c.Schedule.InboxDue(now) {
		return
	}
	n, err := c.PruneInbox(ctx, now.Add(-cfg.Ingest.Retention.Or(config.DefaultInboxRetention)))
	LogPrune(ctx, c.Log, "inbox prune", "inbox pruned", "items", n, err)
}

// pruneWriteKeys deletes write keys older than write_keys.retention,
// done or pending (#415). A pending key's retry then checks the remote
// key or marker instead of the local row.
func (c *Housekeeping) pruneWriteKeys(ctx context.Context, cfg *config.Config) {
	now := c.Now()
	if !c.Schedule.WriteKeysDue(now) {
		return
	}
	n, err := c.PruneWriteKeys(ctx, now.Add(-cfg.WriteKeys.Retention.Or(config.DefaultWriteKeyRetention)))
	LogPrune(ctx, c.Log, "write key prune", "write keys pruned", "keys", n, err)
}

// maintainStore refreshes the store's planner statistics (JOB-191).
func (c *Housekeeping) maintainStore(ctx context.Context, _ *config.Config) {
	if !c.Schedule.StoreDue(c.Now()) {
		return
	}
	if err := c.Maintain(ctx); err != nil && ctx.Err() == nil {
		c.Log.ErrorContext(ctx, "store maintenance", "err", err)
	}
}

// LogPrune reports changes and non-cancellation errors from a prune.
func LogPrune(ctx context.Context, log *slog.Logger, failure, success, key string, n int64, err error) {
	if err != nil {
		if ctx.Err() == nil {
			log.ErrorContext(ctx, failure, "err", err)
		}
	} else if n > 0 {
		log.InfoContext(ctx, success, key, n)
	}
}
