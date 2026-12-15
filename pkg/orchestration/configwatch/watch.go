package configwatch

import (
	"context"
	"io/fs"
	"iter"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

// Watcher debounces changes to jobshop.yaml, includes and pack files on
// the controller clock when reload.watch is on (#533).
type Watcher struct {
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
func (s *State) Watch(log *slog.Logger, clk clock.Clock, current func() *config.Config) *Watcher {
	swapped := make(chan struct{}, 1)
	s.mu.Lock()
	s.swapped = swapped
	s.mu.Unlock()
	cw := &Watcher{current: current, log: log, clock: clk, swapped: swapped, watched: map[string]bool{}}
	cw.Sync()
	return cw
}

// Sync starts, stops or updates the fsnotify watches to match the active
// config.
func (cw *Watcher) Sync() {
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

func (cw *Watcher) close() {
	if cw.w != nil {
		_ = cw.w.Close()
		cw.w = nil
	}
	clear(cw.watched)
	cw.changed, cw.timer = nil, nil
}

// relevant reports whether a change at p is in the watch set.
func (cw *Watcher) relevant(p string) bool {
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
func (cw *Watcher) Changes(ctx context.Context) iter.Seq[[]string] {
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
func (cw *Watcher) event(ev fsnotify.Event) {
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
	cw.timer = cw.clock.After(cw.current().Reload.DebounceDuration())
}
