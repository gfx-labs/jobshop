package control

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// TestLockReleasedWhileFdShared: unlock frees the controller lock even when
// another descriptor for the same open file is still open, as in a child
// forked between lock and unlock that has not exec'd yet (#601).
func TestLockReleasedWhileFdShared(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "controller.lock")
	unlock, err := lockFile(path)
	require.NoError(t, err)

	// Dup the lock's fd, standing in for the forked child's copy.
	ents, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	fd := -1
	for _, e := range ents {
		if l, err := os.Readlink("/proc/self/fd/" + e.Name()); err == nil && l == path {
			fd, err = strconv.Atoi(e.Name())
			require.NoError(t, err)
		}
	}
	require.GreaterOrEqual(t, fd, 0, "lock fd not found")
	shared, err := unix.Dup(fd)
	require.NoError(t, err)
	defer func() { _ = unix.Close(shared) }()

	unlock()
	again, err := lockFile(path)
	require.NoError(t, err, "lock still held through the shared descriptor")
	again()
}

func TestWatchStateHealthAndReload(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	var st watchState

	st.ServingLastGood(errors.New("startup broken"), t0)
	h := st.Health()
	assert.Equal(t, "startup broken", h.ConfigErr)
	assert.Equal(t, t0, h.ConfigErrAt)
	assert.Empty(t, h.WatchErr)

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

	require.NoError(t, st.Reload("manual", func() time.Time { return t1 }, func() error {
		st.Accepted()
		return nil
	}))
	assert.Equal(t, watchHealth{ConfigErrAt: t0, WatchErrAt: t1}, st.Health())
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
	var st watchState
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

	testutil.WriteText(t, filepath.Join(packDir, ".prompt.md.swp"), "x")
	testutil.WriteText(t, filepath.Join(cueDir, "README.md"), "ignored")
	testutil.WriteText(t, filepath.Join(packDir, "prompt.md"), "hello")
	testutil.WriteText(t, filepath.Join(cueDir, "extra.cue"), "package p\n")

	// fsnotify can deliver the two writes in one debounced batch or split them
	// if the first write arms the timer before the second event is read.
	var seen []string
	for len(seen) < 2 {
		for _, f := range fire() {
			if !slices.Contains(seen, f) {
				seen = append(seen, f)
			}
		}
	}
	slices.Sort(seen)
	assert.Equal(t, []string{filepath.Join(cueDir, "extra.cue"), filepath.Join(packDir, "prompt.md")}, seen)

	require.NoError(t, st.Reload("manual", clk.Now, func() error {
		cur.Store(&config.Config{Reload: config.ReloadConfig{Watch: false}})
		return nil
	}))
	cancel()
	<-done
}

func TestConcurrentHousekeepingPasses(t *testing.T) {
	t.Parallel()
	var schedule housekeepingSchedule
	var passes, inbox, keys int
	var wg sync.WaitGroup
	start := make(chan struct{})
	now := time.Unix(0, 0)
	for range 8 {
		wg.Go(func() {
			<-start
			schedule.Run(t.Context(), func() {
				passes++
				if schedule.InboxDue(now) {
					inbox++
				}
				if schedule.WriteKeysDue(now) {
					keys++
				}
			})
		})
	}
	close(start)
	wg.Wait()
	assert.Equal(t, 8, passes, "passes serialize rather than being dropped")
	assert.Equal(t, 1, inbox)
	assert.Equal(t, 1, keys)
}

func TestGroupLogs(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	recs := []logRecord{
		{At: t0, Level: slog.LevelWarn, Msg: "crash release", Attrs: map[string]string{"ticket": "a"}},
		{At: t0.Add(time.Minute), Level: slog.LevelError, Msg: "close session ticket"},
		{At: t0.Add(2 * time.Minute), Level: slog.LevelWarn, Msg: "crash release", Attrs: map[string]string{"ticket": "b"}},
		{At: t0.Add(3 * time.Minute), Level: slog.LevelError, Msg: "crash release"},
	}
	g := groupLogs(recs)
	require.Len(t, g, 3)
	require.Equal(t, "WARN", g[0].Level)
	require.Equal(t, "crash release", g[0].Message)
	require.Equal(t, 2, g[0].Count)
	require.Equal(t, t0, g[0].First)
	require.Equal(t, t0.Add(2*time.Minute), g[0].Last)
	require.Equal(t, "b", g[0].Sample["ticket"])
	// Ties order by most recent last.
	require.Equal(t, "ERROR", g[1].Level)
	require.Equal(t, "crash release", g[1].Message)
	require.Equal(t, "close session ticket", g[2].Message)
	require.Empty(t, groupLogs(nil))
}

func TestIncidentLogSince(t *testing.T) {
	t.Parallel()
	il := &incidentLog{}
	log := slog.New(incidentHandler{Handler: slog.DiscardHandler, log: il}).With("pool", "dev")
	t0 := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	for i, lvl := range []slog.Level{slog.LevelInfo, slog.LevelWarn, slog.LevelError, slog.LevelWarn} {
		r := slog.NewRecord(t0.Add(time.Duration(i)*time.Hour), lvl, "m", 0)
		r.AddAttrs(slog.Int("i", i))
		require.NoError(t, log.Handler().Handle(context.Background(), r))
	}
	all := il.since(time.Time{})
	require.Len(t, all, 3, "info is not kept")
	require.Equal(t, "dev", all[0].Attrs["pool"])
	require.Equal(t, "1", all[0].Attrs["i"])
	got := il.since(t0.Add(2 * time.Hour))
	require.Len(t, got, 2, "boundary is inclusive")
	require.Equal(t, "2", got[0].Attrs["i"])
	require.Empty(t, il.since(t0.Add(4*time.Hour)))
}

func TestIncidentLogCap(t *testing.T) {
	t.Parallel()
	il := &incidentLog{}
	t0 := time.Now()
	for i := range incidentCap + 10 {
		il.add(logRecord{At: t0.Add(time.Duration(i)), Msg: "m"})
	}
	all := il.since(time.Time{})
	require.Len(t, all, incidentCap)
	require.Equal(t, t0.Add(10), all[0].At)
}

func TestHookAcceptedManifestBindsAuthority(t *testing.T) {
	t.Parallel()
	changes := map[string]func(*testing.T, config.Root, *config.Config){
		"selector": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			w := cfg.Workflows["demo-dynamic"]
			w.OnStart = strings.TrimSuffix(w.OnStart, ":begin") + ":alternate"
			cfg.Workflows["demo-dynamic"] = w
		},
		"owner": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			cfg.Workflows["other"] = cfg.Workflows["demo-dynamic"]
			delete(cfg.Workflows, "demo-dynamic")
		},
		"instance": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			cfg.Instances[0].Pools = append(cfg.Instances[0].Pools, "sibling-dev")
		},
		"grant": func(_ *testing.T, _ config.Root, cfg *config.Config) {
			cfg.Automation.Shell = true
		},
		"credential": func(t *testing.T, root config.Root, _ *config.Config) {
			testutil.WriteText(t, filepath.Join(root.Dir, "credential"), "rotated")
		},
		"source": func(t *testing.T, root config.Root, _ *config.Config) {
			path := filepath.Join(root.Dir, "pack", "hooks.star")
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			testutil.WriteFile(t, path, append(data, []byte("\n# changed\n")...), 0o600)
		},
		"asset_root": func(t *testing.T, root config.Root, _ *config.Config) {
			path := filepath.Join(root.Dir, "pack")
			require.NoError(t, os.Rename(path, path+"-original"))
			require.NoError(t, os.Mkdir(path+"-replacement", 0o700))
			data, err := os.ReadFile(filepath.Join(path+"-original", "hooks.star"))
			require.NoError(t, err)
			testutil.WriteFile(t, filepath.Join(path+"-replacement", "hooks.star"), data, 0o600)
			require.NoError(t, os.Symlink(path+"-replacement", path))
		},
		"root": nil,
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			root := config.Root{Dir: t.TempDir()}
			require.NoError(t, os.Mkdir(filepath.Join(root.Dir, "pack"), 0o700))
			host := `projects: {js: {}}
agents: {fake: {command: "false"}}
pack: pack.cue
automation:
  credentials:
    api:
      origins: [https://example.com]
      header: X-API-Key
      secret: credential
`
			pack := `packs: demo: {
path: "pack"
pools: dev: {project: "js", agent: "fake", max_sessions: 0, dir: "."}
workflows: dynamic: {
 project: "js"
 on_start: "hooks.star:begin"
 on_step_completed: "hooks.star:completed"
}
}`
			script := "def begin(run):\n    return []\ndef alternate(run):\n    return []\ndef completed(run, step):\n    return []\n"
			testutil.WriteText(t, root.Config(), host)
			testutil.WriteText(t, filepath.Join(root.Dir, "pack.cue"), pack)
			testutil.WriteText(t, filepath.Join(root.Dir, "pack", "hooks.star"), script)
			testutil.WriteText(t, filepath.Join(root.Dir, "credential"), "accepted")
			cfg, err := config.Load(root)
			require.NoError(t, err)
			accepted, err := prepareConfig(cfg, root)
			require.NoError(t, err)
			require.NoError(t, config.SaveLastGood(root.LastGood(), accepted.cfg))
			saved, err := config.LoadLastGood(root.LastGood())
			require.NoError(t, err)
			_, err = prepareConfig(saved, root)
			require.NoError(t, err, "unchanged accepted metadata must survive the real envelope")
			if change != nil {
				change(t, root, saved)
			}
			if name == "root" {
				newRoot := config.Root{Dir: t.TempDir()}
				testutil.WriteText(t, filepath.Join(newRoot.Dir, "credential"), "accepted")
				root = newRoot
			}
			_, err = prepareConfig(saved, root)
			require.ErrorContains(t, err, "accepted hook manifest changed")
		})
	}
}

// maintainCounter counts Maintain calls.
type maintainCounter struct {
	store.Store
	n int
}

func (m *maintainCounter) Maintain(context.Context) error { m.n++; return nil }

// TestMaintainStoreInterval: the first tick leaves the statistics Open
// built alone, then the step runs once per interval (JOB-191).
func TestMaintainStoreInterval(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC))
	st := &maintainCounter{}
	c := &Controller{store: st, opt: Options{Clock: clk}, log: slog.New(slog.DiscardHandler)}
	ctx := t.Context()

	c.maintainStore(ctx, nil)
	assert.Zero(t, st.n, "Open just did it")
	clk.Advance(6*time.Hour - time.Minute)
	c.maintainStore(ctx, nil)
	assert.Zero(t, st.n, "not yet")
	clk.Advance(time.Minute)
	c.maintainStore(ctx, nil)
	assert.Equal(t, 1, st.n, "due")
	c.maintainStore(ctx, nil)
	assert.Equal(t, 1, st.n, "once per interval")
}
