// Package housekeeping schedules cleanup and maintenance outside the supervisor tick.
package housekeeping

import (
	"context"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

// Schedule serializes passes and tracks each step's last attempt. Its zero
// value is ready to use. Call the Due methods only inside Run.
type Schedule struct {
	mu           sync.Mutex
	inbox        time.Time
	writeKeys    time.Time
	syncJournals time.Time
	artifacts    time.Time
	learnings    time.Time
	store        time.Time
}

// Pump checks for due work at startup and every minute until shutdown.
func Pump(ctx context.Context, clk clock.Clock, run func()) {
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
