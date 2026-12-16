package journal

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// CompressEvery spaces compression sweeps; the first runs on start.
const CompressEvery = time.Hour

// Sweeper spaces background compression sweeps. Its state is tick-only
// except running, which the sweep goroutine clears.
type Sweeper struct {
	Store      store.Store
	SessionDir func(id string) string
	Log        *slog.Logger

	at      time.Time // the last sweep start
	running atomic.Bool
}

// LastSweep is when the last sweep started; zero before the first.
func (s *Sweeper) LastSweep() time.Time { return s.at }

// Running reports whether a sweep is in progress.
func (s *Sweeper) Running() bool { return s.running.Load() }

// Maybe starts a sweep via goFn when one is due and none is running: a
// large journal takes seconds and the tick must not wait on it. Call it
// from the tick only.
func (s *Sweeper) Maybe(ctx context.Context, now time.Time, cfg config.JournalCompress, goFn func(func())) {
	if cfg.AfterDuration() <= 0 {
		return
	}
	if !s.at.IsZero() && now.Sub(s.at) < CompressEvery {
		return
	}
	if !s.running.CompareAndSwap(false, true) {
		return
	}
	s.at = now
	cutoff := now.Add(-cfg.AfterDuration())
	goFn(func() {
		defer s.running.Store(false)
		if _, err := Compress(ctx, s.Store, s.SessionDir, cutoff, cfg.Level, s.Log); err != nil && ctx.Err() == nil && s.Log != nil {
			s.Log.ErrorContext(ctx, "journal compress", "err", err)
		}
	})
}

// Compress compresses, one at a time, the plain journal of every session
// closed before cutoff. It returns how many it compressed.
func Compress(ctx context.Context, st store.Store, sessionDir func(id string) string, cutoff time.Time, level int, log *slog.Logger) (int, error) {
	// The thread's IO priority is set below; keep this goroutine on it.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	lowIOPriority()
	closed, err := st.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusClosed})
	if err != nil {
		return 0, err
	}
	n := 0
	var errs []error
	for _, t := range closed {
		if ctx.Err() != nil {
			break
		}
		if t.ClosedAt.IsZero() || !t.ClosedAt.Before(cutoff) {
			continue
		}
		dir := sessionDir(t.ID)
		plain := filepath.Join(dir, host.JournalFile)
		st, err := os.Stat(plain)
		if err != nil {
			continue // none, or already compressed
		}
		if err := host.CompressJournal(dir, level); err != nil {
			errs = append(errs, err)
			continue
		}
		after := int64(-1)
		if zs, err := os.Stat(filepath.Join(dir, host.CompressedJournalFile)); err == nil {
			after = zs.Size()
		}
		if log != nil {
			log.InfoContext(ctx, "journal compressed", "session", t.ID, "bytes_before", st.Size(), "bytes_after", after)
		}
		n++
	}
	return n, errors.Join(errs...)
}
