package configwatch_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/configwatch"
	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStateHealthAndReload(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	var st configwatch.State

	st.ServingLastGood(errors.New("startup broken"), t0)
	h := st.Health()
	assert.Equal(t, "startup broken", h.ConfigErr)
	assert.Equal(t, t0, h.ConfigErrAt)
	assert.Empty(t, h.WatchErr)

	// Watch reload error records WatchErr; manual reload error preserves it.
	t1 := t0.Add(time.Minute)
	err := st.Reload("watch", func() time.Time { return t1 }, func() error { return errors.New("watch failed") })
	require.ErrorContains(t, err, "watch failed")
	h = st.Health()
	assert.Equal(t, "watch failed", h.WatchErr)
	assert.Equal(t, t1, h.WatchErrAt)

	err = st.Reload("manual", func() time.Time { return t1.Add(time.Minute) }, func() error { return errors.New("manual failed") })
	require.ErrorContains(t, err, "manual failed")
	assert.Equal(t, "watch failed", st.Health().WatchErr)
	assert.Equal(t, t1, st.Health().WatchErrAt)

	// Accepted clears both startup and watch errors.
	require.NoError(t, st.Reload("manual", func() time.Time { return t1 }, func() error {
		st.Accepted()
		return nil
	}))
	assert.Equal(t, configwatch.Health{ConfigErrAt: t0, WatchErrAt: t1}, st.Health())
}

func TestWatcherDebouncesRelevantEditsAndResyncs(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "jobshop.yaml")
	packDir := filepath.Join(dir, "pack")
	cueDir := filepath.Join(dir, "cue")
	require.NoError(t, os.MkdirAll(packDir, 0o755))
	require.NoError(t, os.MkdirAll(cueDir, 0o755))
	testutil.WriteText(t, cfgFile, "one\n")

	var cur atomic.Pointer[config.Config]
	cur.Store(&config.Config{
		Reload: config.ReloadConfig{Watch: true, Debounce: "2s"},
		Watch: pack.WatchPaths{
			Files:   []string{cfgFile},
			Dirs:    []string{packDir},
			CUEDirs: []string{cueDir},
		},
	})

	clk := clock.NewFake(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	var st configwatch.State
	w := st.Watch(testutil.DiscardLog(), clk, cur.Load)

	ctx, cancel := context.WithCancel(t.Context())
	batches := make(chan []string, 4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for files := range w.Changes(ctx) {
			batches <- files
		}
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	fire := func() []string {
		t.Helper()
		for range 50 {
			require.True(t, clk.WaitFor(1, t.Context().Done()))
			clk.Advance(2 * time.Second)
			stop, rearmed := make(chan struct{}), make(chan struct{})
			go func() {
				if clk.WaitFor(1, stop) {
					close(rearmed)
				}
			}()
			select {
			case b := <-batches:
				close(stop)
				return b
			case <-rearmed:
			}
		}
		t.Fatal("debounce never fired")
		return nil
	}

	// Ignored swap files and non-CUE files in CUEDirs do not arm the timer.
	testutil.WriteText(t, filepath.Join(packDir, ".prompt.md.swp"), "x")
	testutil.WriteText(t, filepath.Join(cueDir, "README.md"), "ignored")
	testutil.WriteText(t, filepath.Join(packDir, "prompt.md"), "hello")
	testutil.WriteText(t, filepath.Join(cueDir, "extra.cue"), "package p\n")

	got := fire()
	assert.Equal(t, []string{filepath.Join(cueDir, "extra.cue"), filepath.Join(packDir, "prompt.md")}, got)

	// Disabling watch via Reload notifies the watcher to close fsnotify watches.
	require.NoError(t, st.Reload("manual", clk.Now, func() error {
		cur.Store(&config.Config{Reload: config.ReloadConfig{Watch: false}})
		return nil
	}))
	cancel()
	<-done
}
