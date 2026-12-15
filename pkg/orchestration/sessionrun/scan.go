package sessionrun

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// endedBackfillBatch bounds how many old closed sessions one pass fills.
const endedBackfillBatch = 100

// HostEnded reads a stopped host's state from its session directory.
func HostEnded(dir string) domain.SessionEnded {
	e := domain.SessionEnded{HostPid: session.HostPid(dir)}
	if ex, ok := host.ReadExit(dir); ok {
		e.Exit = ex.Reason
	}
	if seq, at := host.JournalTail(dir); seq > 0 {
		e.Seq, e.SeqTime = seq, &at
	}
	return e
}

// Scan publishes live orphans and backfills closed tickets in bounded batches.
// The controller supplies saveEnded so all ticket writes stay there.
func (s Scanner) Scan(ctx context.Context, threshold time.Duration, hook func(string), saveEnded func(context.Context, string)) {
	tm := &scanTimes{now: s.Now, hook: hook, last: s.Now()}
	defer tm.report(ctx, s.Log, threshold)
	open, err := s.Store.List(ctx, store.Filter{Kind: domain.KindSession, Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress}, Limit: math.MaxInt32})
	tm.mark(&tm.ListOpen, "list_open")
	if err != nil {
		return
	}
	closed := closedSessions{store: s.Store, log: s.Log}
	// Until Ended is filled the closed tickets are needed for the backfill
	// anyway: read them once before the walk, so the walk does not read one
	// ticket per directory (#1345).
	s.State.mu.Lock()
	done := s.State.endedFilled
	s.State.mu.Unlock()
	var listErr error
	if !done {
		listErr = closed.load(ctx)
		tm.mark(&tm.ListClosed, "list_closed")
	}
	orphans := s.walk(ctx, open, closed.has, tm.directory)
	tm.mark(&tm.Walk, "walk")
	tm.Orphans = len(orphans)
	s.State.mu.Lock()
	s.State.orphans = orphans
	s.State.scanned = true
	s.State.mu.Unlock()
	if !done && listErr == nil {
		defer tm.mark(&tm.Backfill, "backfill")
		if tm.fillEnded(ctx, orphans, closed.list, saveEnded) {
			s.State.mu.Lock()
			s.State.endedFilled = true
			s.State.mu.Unlock()
		}
	}
}

// scanTimes is where one scan spent its time (JOB-221): the substeps,
// what each walked, and the slowest single directory or session, so a
// slow scan names its cause.
type scanTimes struct {
	now                                  func() time.Time
	hook                                 func(string)
	last                                 time.Time
	ListOpen, Walk, ListClosed, Backfill time.Duration
	Dirs, Orphans, Filled                int
	SlowestDir, SlowestEnded             time.Duration
	SlowestDirID, SlowestEndedID         string
}

func (s scanTimes) total() time.Duration { return s.ListOpen + s.Walk + s.ListClosed + s.Backfill }

// attrs is the span and log form of the times.
func (s scanTimes) attrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Float64("jobshop.scan.list_open_seconds", s.ListOpen.Seconds()),
		attribute.Float64("jobshop.scan.walk_seconds", s.Walk.Seconds()),
		attribute.Int("jobshop.scan.dirs", s.Dirs),
		attribute.Int("jobshop.scan.orphans", s.Orphans),
		attribute.Float64("jobshop.scan.slowest_dir_seconds", s.SlowestDir.Seconds()),
		attribute.String("jobshop.scan.slowest_dir", s.SlowestDirID),
		attribute.Float64("jobshop.scan.list_closed_seconds", s.ListClosed.Seconds()),
		attribute.Float64("jobshop.scan.backfill_seconds", s.Backfill.Seconds()),
		attribute.Int("jobshop.scan.backfilled", s.Filled),
		attribute.Float64("jobshop.scan.slowest_ended_seconds", s.SlowestEnded.Seconds()),
		attribute.String("jobshop.scan.slowest_ended", s.SlowestEndedID),
	}
}

// mark adds the elapsed time to the current substep.
func (s *scanTimes) mark(d *time.Duration, name string) {
	if s.hook != nil {
		s.hook(name)
	}
	now := s.now()
	*d += now.Sub(s.last)
	s.last = now
}

// directory records one directory and tracks the slowest lookup.
func (s *scanTimes) directory(id string, took time.Duration) {
	s.Dirs++
	if took > s.SlowestDir {
		s.SlowestDir, s.SlowestDirID = took, id
	}
}

// report annotates the scan span and logs slow scans.
func (s *scanTimes) report(ctx context.Context, log *slog.Logger, threshold time.Duration) {
	trace.SpanFromContext(ctx).SetAttributes(s.attrs()...)
	if s.total() < threshold {
		return
	}
	args := []any{"seconds", fmt.Sprintf("%.3f", s.total().Seconds())}
	for _, kv := range s.attrs() {
		args = append(args, strings.TrimPrefix(string(kv.Key), "jobshop.scan."), kv.Value.String())
	}
	log.WarnContext(ctx, "slow scan_sessions", args...)
}

// fillEnded skips live orphans and reports whether backfill is complete.
func (s *scanTimes) fillEnded(ctx context.Context, orphans []string, closed []store.ClosedSession, save func(context.Context, string)) bool {
	n := 0
	for _, cs := range closed {
		if cs.Ended || slices.Contains(orphans, cs.ID) {
			continue // host still running: filled once it is reaped
		}
		if n == endedBackfillBatch {
			return false
		}
		n++
		s.Filled++
		start := s.now()
		save(ctx, cs.ID)
		if took := s.now().Sub(start); took > s.SlowestEnded {
			s.SlowestEnded, s.SlowestEndedID = took, cs.ID
		}
	}
	return true
}
