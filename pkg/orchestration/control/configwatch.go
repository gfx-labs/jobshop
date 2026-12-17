package control

import (
	"context"
	"io/fs"
	"iter"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

// watchState serializes config reloads, watches their inputs and tracks load
// failures for one controller. Its zero value is ready to use.
type watchState struct {
	reloadMu sync.Mutex

	// Attention can read health during a reload, even from the reload itself.
	mu      sync.Mutex
	health  watchHealth
	swapped chan struct{}
}

// watchHealth reports startup fallback (#227) and failed watch reloads (#533).
type watchHealth struct {
	ConfigErr, WatchErr     string
	ConfigErrAt, WatchErrAt time.Time
}

// Health returns the latest startup and watcher errors together.
func (s *watchState) Health() watchHealth {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.health
}

// ServingLastGood records the pack error the controller started past.
func (s *watchState) ServingLastGood(err error, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health.ConfigErr, s.health.ConfigErrAt = err.Error(), at
}

// Reload serializes the read and all its effects so the last file read wins.
// Manual failures leave any prior watch failure in place.
func (s *watchState) Reload(by string, now func() time.Time, apply func() error) (err error) {
	defer func() {
		if err == nil {
			s.notify()
		}
	}()
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	err = apply()
	if err != nil && by == "watch" {
		message, at := err.Error(), now()
		s.mu.Lock()
		s.health.WatchErr, s.health.WatchErrAt = message, at
		s.mu.Unlock()
	}
	return err
}

// Accepted clears both failures before the controller publishes the change.
func (s *watchState) Accepted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health.ConfigErr, s.health.WatchErr = "", ""
}

func (s *watchState) notify() {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Only one resync is needed per burst. The channel is nil before Watch.
	select {
	case s.swapped <- struct{}{}:
	default:
	}
}

// configWatcher debounces changes to jobshop.yaml, includes and pack files on
// the controller clock when reload.watch is on (#533).
type configWatcher struct {
	current func() *config.Config
	log     *slog.Logger
	clock   clock.Clock
	swapped <-chan struct{}
	w       *fsnotify.Watcher
	paths   pack.WatchPaths
	watched map[string]bool // dirs given to fsnotify
	changed []string        // files changed since the last reload
	timer   <-chan time.Time
}

// Watch installs the initial watches. Run Changes once on the returned watcher.
func (s *watchState) Watch(log *slog.Logger, clk clock.Clock, current func() *config.Config) *configWatcher {
	swapped := make(chan struct{}, 1)
	s.mu.Lock()
	s.swapped = swapped
	s.mu.Unlock()
	cw := &configWatcher{current: current, log: log, clock: clk, swapped: swapped, watched: map[string]bool{}}
	cw.Sync()
	return cw
}

// Sync starts, stops or updates the fsnotify watches to match the active
// config.
func (cw *configWatcher) Sync() {
	cfg := cw.current()
	if !cfg.Reload.Watch {
		cw.close()
		return
	}
	if cw.w == nil {
		w, err := fsnotify.NewWatcher()
		if err != nil {
			cw.log.Error("config watch: start", "err", err)
			return
		}
		cw.w = w
	}
	cw.paths = cfg.Watch
	want := map[string]bool{}
	for _, f := range cw.paths.Files {
		// The parent dir, so an editor's rename-over still shows up.
		want[filepath.Dir(f)] = true
	}
	for _, d := range cw.paths.Dirs {
		_ = filepath.WalkDir(d, func(p string, e fs.DirEntry, err error) error {
			if err == nil && e.IsDir() {
				want[p] = true
			}
			return nil
		})
	}
	for _, d := range cw.paths.CUEDirs {
		want[d] = true
	}
	for d := range cw.watched {
		if !want[d] {
			_ = cw.w.Remove(d)
			delete(cw.watched, d)
		}
	}
	for d := range want {
		if cw.watched[d] {
			continue
		}
		if err := cw.w.Add(d); err != nil {
			cw.log.Warn("config watch: add", "dir", d, "err", err)
			continue
		}
		cw.watched[d] = true
	}
}

func (cw *configWatcher) close() {
	if cw.w != nil {
		_ = cw.w.Close()
		cw.w = nil
	}
	clear(cw.watched)
	cw.changed, cw.timer = nil, nil
}

// relevant reports whether a change at p is in the watch set.
func (cw *configWatcher) relevant(p string) bool {
	if pack.IgnoredChange(p) {
		return false
	}
	p = filepath.Clean(p)
	if slices.Contains(cw.paths.Files, p) {
		return true
	}
	if filepath.Ext(p) == ".cue" && slices.Contains(cw.paths.CUEDirs, filepath.Dir(p)) {
		return true
	}
	return slices.ContainsFunc(cw.paths.Dirs, func(d string) bool {
		return p == d || strings.HasPrefix(p, d+string(filepath.Separator))
	})
}

// Changes yields debounced edits until ctx ends. Call Sync after reloading
// each batch, since the new config may add or drop packs.
func (cw *configWatcher) Changes(ctx context.Context) iter.Seq[[]string] {
	return func(yield func([]string) bool) {
		defer cw.close()
		for {
			var events <-chan fsnotify.Event
			var errs <-chan error
			if cw.w != nil {
				events, errs = cw.w.Events, cw.w.Errors
			}
			select {
			case <-ctx.Done():
				return
			case <-cw.swapped:
				cw.Sync()
			case ev, ok := <-events:
				if !ok {
					cw.w = nil
					continue
				}
				cw.event(ev)
			case err, ok := <-errs:
				if ok {
					cw.log.WarnContext(ctx, "config watch", "err", err)
				}
			case <-cw.timer:
				files := cw.changed
				cw.changed, cw.timer = nil, nil
				slices.Sort(files)
				if !yield(files) {
					return
				}
			}
		}
	}
}

// event records a change and restarts the debounce.
func (cw *configWatcher) event(ev fsnotify.Event) {
	if ev.Op == fsnotify.Chmod || !cw.relevant(ev.Name) {
		return
	}
	if ev.Op.Has(fsnotify.Create) {
		// A new subdir in a pack dir needs its own watch.
		cw.Sync()
	}
	if !slices.Contains(cw.changed, ev.Name) {
		cw.changed = append(cw.changed, ev.Name)
	}
	cw.timer = cw.clock.After(cw.current().Reload.Debounce.Or(config.DefaultReloadDebounce))
}
