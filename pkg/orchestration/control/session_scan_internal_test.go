package control

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func sessionScanController(t *testing.T, pruneAfter string) (*Controller, *scanClock, *lockedBuf) {
	t.Helper()
	dir := t.TempDir()
	root := config.Root{Dir: dir}
	cfg := &config.Config{
		Projects: map[string]config.Project{"js": {}},
		Agents:   map[string]config.Agent{"fake": {Command: "/bin/false"}},
		Pools:    map[string]config.Pool{"dev": {Agent: "fake", Dir: dir}},
		Sessions: config.Sessions{PruneAfter: config.Days(pruneAfter)},
	}
	clk := defaultClock()
	c := fixtureController(t, root, cfg, clk, nil)
	var logBuf lockedBuf
	c.log = slog.New(slog.NewTextHandler(&logBuf, nil))
	c.hostAlive = func(string) bool { return false }
	return c, clk, &logBuf
}

func pruneFixture(t *testing.T, root config.Root, id string) {
	t.Helper()
	dir := root.SessionDir(id)
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "scratch"), 0o700))
	for _, f := range []string{"journal.ndjson", "journal.idx", "spec.json", "exit.json", "host.log", "host.pid", "isolation.json", "scratch/tmp"} {
		testutil.WriteText(t, filepath.Join(dir, f), "x")
	}
}

func dirFiles(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []string
	for _, e := range ents {
		if e.Name() != deadMarkerFile { // the scan's own marker, not session state
			out = append(out, e.Name())
		}
	}
	return out
}

// TestBackfillEnded (JOB-32): sessions closed before Ended existed get it
// from their directory on a scan pass.
func TestBackfillEnded(t *testing.T) {
	t.Parallel()
	c, _, _ := sessionScanController(t, "")
	ctx := t.Context()
	sess := storetest.CreateSession(t, c.store, "dev")
	dir := c.root.SessionDir(sess.ID)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	testutil.WriteText(t, filepath.Join(dir, host.ExitFile), `{"reason":"old exit"}`)
	storetest.Close(t, c.store, sess.ID, "done")

	c.scanSessions(ctx)
	got := mustGet(t, c, sess.ID)
	f, err := domain.DecodeFields[domain.SessionFields](got)
	require.NoError(t, err)
	require.NotNil(t, f.Ended)
	assert.Equal(t, "old exit", f.Ended.Exit)
}

// TestPruneSessions (#1324): with sessions.prune_after set, a closed
// session whose host is dead and which closed longer ago than the age loses
// everything but its journal, index, spec and exit files.
func TestPruneSessions(t *testing.T) {
	t.Parallel()
	c, clk, _ := sessionScanController(t, "7d")
	ctx := t.Context()

	mk := func(closed bool) domain.Ticket {
		s := storetest.CreateSession(t, c.store, "dev")
		pruneFixture(t, c.root, s.ID)
		if closed {
			storetest.Close(t, c.store, s.ID, "done")
		}
		return s
	}
	old := mk(true)
	oldLive := mk(true)
	open := mk(false)
	clk.advance(10 * 24 * time.Hour)
	young := mk(true)
	pruneFixture(t, c.root, "js-s-noticket")

	pass := func() {
		c.scanSessions(ctx)
		c.pruneSessions(ctx, c.config())
	}

	// A host starts between scan and prune: prune rechecks it and forgets dead cache.
	c.hostAlive = func(string) bool { return false }
	c.scanSessions(ctx)
	c.hostAlive = func(dir string) bool { return filepath.Base(dir) == oldLive.ID }
	c.pruneSessions(ctx, c.config())
	assert.ElementsMatch(t, []string{"exit.json", "journal.idx", "journal.ndjson", "spec.json"}, dirFiles(t, c.root.SessionDir(old.ID)))
	for _, id := range []string{oldLive.ID, open.ID, young.ID, "js-s-noticket"} {
		assert.Len(t, dirFiles(t, c.root.SessionDir(id)), 8, "%s is kept whole", id)
	}

	pass()
	assert.Equal(t, []string{oldLive.ID}, c.scannedOrphans(ctx, nil))
	assert.Len(t, dirFiles(t, c.root.SessionDir(oldLive.ID)), 8)

	// The live host stops: it is dead and old, so it goes on the next pass.
	c.hostAlive = func(string) bool { return false }
	pass()
	assert.Len(t, dirFiles(t, c.root.SessionDir(oldLive.ID)), 4)
	assert.Len(t, dirFiles(t, c.root.SessionDir(young.ID)), 8)

	// The young one ages past the limit.
	clk.advance(8 * 24 * time.Hour)
	pass()
	assert.Len(t, dirFiles(t, c.root.SessionDir(young.ID)), 4)
	assert.Len(t, dirFiles(t, c.root.SessionDir(open.ID)), 8, "an open ticket is never pruned")
	assert.Len(t, dirFiles(t, c.root.SessionDir("js-s-noticket")), 8, "no ticket, no prune")
}

// TestPruneSessionsOffByDefault: without sessions.prune_after nothing is
// removed, however old the session.
func TestPruneSessionsOffByDefault(t *testing.T) {
	t.Parallel()
	c, clk, _ := sessionScanController(t, "")
	ctx := t.Context()
	s := storetest.CreateSession(t, c.store, "dev")
	pruneFixture(t, c.root, s.ID)
	storetest.Close(t, c.store, s.ID, "done")
	clk.advance(400 * 24 * time.Hour)

	c.scanSessions(ctx)
	c.pruneSessions(ctx, c.config())
	assert.Len(t, dirFiles(t, c.root.SessionDir(s.ID)), 8)
}

// TestPruneSessionsReopened: a closed session that is reopened after it was
// found dead is no longer a candidate.
func TestPruneSessionsReopened(t *testing.T) {
	t.Parallel()
	c, clk, _ := sessionScanController(t, "7d")
	ctx := t.Context()
	s := storetest.CreateSession(t, c.store, "dev")
	pruneFixture(t, c.root, s.ID)
	storetest.Close(t, c.store, s.ID, "done")
	c.scanSessions(ctx)

	_, err := store.Reopen(ctx, c.store, "controller", s.ID)
	require.NoError(t, err)
	clk.advance(30 * 24 * time.Hour)
	c.pruneSessions(ctx, c.config())
	assert.Len(t, dirFiles(t, c.root.SessionDir(s.ID)), 8, "reopened: kept")
	c.scanSessions(ctx)
	c.pruneSessions(ctx, c.config())
	assert.Len(t, dirFiles(t, c.root.SessionDir(s.ID)), 8, "reopened: kept")

	// After the next close the old dead-host result must not hide a live host.
	storetest.Close(t, c.store, s.ID, "done")
	c.hostAlive = func(string) bool { return true }
	c.scanSessions(ctx)
	assert.Equal(t, []string{s.ID}, c.scannedOrphans(ctx, nil))
}

// TestScanSessionsSlowSubstep (JOB-221): a scan at or over the threshold
// logs "slow scan_sessions" with substep times; a fast scan logs nothing.
func TestScanSessionsSlowSubstep(t *testing.T) {
	t.Parallel()
	c, clk, logBuf := sessionScanController(t, "")
	c.scanSessions(t.Context())
	assert.NotContains(t, logBuf.String(), "slow scan_sessions")

	require.NoError(t, os.MkdirAll(c.root.SessionDir("js-s-old"), 0o700))
	c.scanHook = func(name string) {
		if name == "walk" {
			clk.advance(31 * time.Second)
		}
	}
	c.scanSessions(t.Context())
	out := logBuf.String()
	assert.Contains(t, out, "slow scan_sessions")
	assert.Contains(t, out, "walk_seconds=31")
	assert.Contains(t, out, "list_open_seconds=0")
	assert.Contains(t, out, "dirs=1")
	assert.Contains(t, out, "seconds=31.000")
}

// TestScanSessionsSkipsDeadClosed (#1311, #1558): a closed dead session is
// probed once; live orphans are probed on every scan; a ticketless dir with
// a stopped host is probed once per idleRecheck.
func TestScanSessionsSkipsDeadClosed(t *testing.T) {
	t.Parallel()
	c, clk, _ := sessionScanController(t, "")
	ctx := t.Context()

	mk := func() domain.Ticket {
		s := storetest.CreateSession(t, c.store, "dev")
		require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
		return s
	}
	const dead = 5
	for range dead {
		storetest.Close(t, c.store, mk().ID, "done")
	}
	live := mk()
	storetest.Close(t, c.store, live.ID, "done")
	open := mk()
	require.NoError(t, os.MkdirAll(c.root.SessionDir("js-s-noticket"), 0o700))

	alive := map[string]bool{live.ID: true}
	probes := map[string]int{}
	c.hostAlive = func(dir string) bool {
		id := filepath.Base(dir)
		probes[id]++
		return alive[id]
	}
	total := func() (n int) {
		for _, v := range probes {
			n += v
		}
		return n
	}

	c.scanSessions(ctx)
	assert.Equal(t, dead+2, total(), "first scan probes every directory but the open session")
	assert.Zero(t, probes[open.ID])
	ids := c.scannedOrphans(ctx, nil)
	require.Equal(t, []string{live.ID}, ids, "closed ticket with a live host is an orphan")
	ids[0] = "changed"
	assert.Equal(t, []string{live.ID}, c.scannedOrphans(ctx, nil), "readers cannot change the published scan")

	clear(probes)
	fresh := mk()
	storetest.Close(t, c.store, fresh.ID, "done")
	c.scanSessions(ctx)
	assert.Equal(t, 2, total(), "second scan probes the live host and the new dir, not the idle ticketless dir")
	assert.Equal(t, 1, probes[live.ID])
	assert.Equal(t, 1, probes[fresh.ID])
	assert.Zero(t, probes["js-s-noticket"])
	assert.Equal(t, []string{live.ID}, c.scannedOrphans(ctx, nil))

	alive[live.ID] = false
	clear(probes)
	c.scanSessions(ctx)
	assert.Empty(t, c.scannedOrphans(ctx, nil), "the stopped host is no longer an orphan")
	clear(probes)
	c.scanSessions(ctx)
	assert.Zero(t, total(), "nothing is probed once the live host is cached dead and the other dir is idle")

	// The recheck finds a host that started in the idle dir.
	alive["js-s-noticket"] = true
	clear(probes)
	c.scanSessions(ctx)
	assert.Empty(t, c.scannedOrphans(ctx, nil))
	clk.advance(idleRecheck)
	c.scanSessions(ctx)
	assert.Equal(t, 1, total(), "only the idle dir is probed after idleRecheck")
	assert.Equal(t, []string{"js-s-noticket"}, c.scannedOrphans(ctx, nil))
}

// TestScanSessionsParallelProbe (#1354): a walk with many directories to
// probe overlaps the probes, but still reports each directory once, in
// directory order, with the same orphans as a sequential walk. The first
// probe waits for a second one to start, so a sequential walk would hang.
func TestScanSessionsParallelProbe(t *testing.T) {
	t.Parallel()
	c := &Controller{root: config.Root{Dir: t.TempDir()}}
	n := session.ParallelProbeMin * 3
	var ids, live []string
	for i := range n {
		id := fmt.Sprintf("js-s-%04d", i)
		require.NoError(t, os.MkdirAll(c.root.SessionDir(id), 0o700))
		ids = append(ids, id)
		if i%50 == 7 {
			live = append(live, id)
		}
	}
	var mu sync.Mutex
	probes := map[string]int{}
	overlap := make(chan struct{})
	var first atomic.Bool
	var release sync.Once
	c.hostAlive = func(dir string) bool {
		id := filepath.Base(dir)
		mu.Lock()
		probes[id]++
		mu.Unlock()
		if first.CompareAndSwap(false, true) {
			<-overlap
		} else {
			release.Do(func() { close(overlap) })
		}
		return slices.Contains(live, id)
	}
	var seen []string
	closed := func(context.Context, string) bool { return false }
	got := c.walkSessionDirs(t.Context(), nil, closed, func(id string, _ time.Duration) { seen = append(seen, id) })
	assert.Equal(t, live, got, "orphans keep directory order")
	assert.Equal(t, ids, seen, "each reports every directory once, in order")
	for _, id := range ids {
		assert.Equal(t, 1, probes[id], id)
	}
}

type readCounter struct {
	store.Store
	gets, lists, closedReads atomic.Int64
}

func (r *readCounter) ClosedSessions(ctx context.Context) ([]store.ClosedSession, error) {
	r.closedReads.Add(1)
	return r.Store.ClosedSessions(ctx)
}

func (r *readCounter) Get(ctx context.Context, id string) (domain.Ticket, error) {
	r.gets.Add(1)
	return r.Store.Get(ctx, id)
}

func (r *readCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	r.lists.Add(1)
	return r.Store.List(ctx, f)
}

// TestScanSessionsFirstScanReadsOnce (#1345, #1361): the first scan reads
// closed sessions in one ClosedSessions call instead of N Gets.
func TestScanSessionsFirstScanReadsOnce(t *testing.T) {
	t.Parallel()
	walkReads := func(t *testing.T, dirs int) (gets, lists int64) {
		t.Helper()
		c, _, _ := sessionScanController(t, "")
		ctx := t.Context()
		rc := &readCounter{Store: c.store}
		c.store = rc
		for range dirs {
			s := storetest.CreateSession(t, rc, "dev")
			require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
			storetest.Close(t, rc, s.ID, "done")
		}
		var gets0 int64
		lists0 := rc.lists.Load()
		c.scanHook = func(name string) {
			switch name {
			case "list_closed":
				gets0 = rc.gets.Load()
			case "walk":
				gets = rc.gets.Load() - gets0
			}
		}
		c.scanSessions(ctx)
		lists = rc.lists.Load() - lists0
		c.hostAlive = func(dir string) bool {
			t.Errorf("unexpected second probe of %s", dir)
			return false
		}
		c.orphans(ctx, nil)
		return gets, lists
	}
	g1, l1 := walkReads(t, 20)
	g2, l2 := walkReads(t, 90)
	assert.Zero(t, g1)
	assert.Zero(t, g2)
	assert.Equal(t, int64(1), l1)
	assert.Equal(t, l1, l2)

	t.Run("steady state", func(t *testing.T) {
		t.Parallel()
		c, _, _ := sessionScanController(t, "")
		ctx := t.Context()
		rc := &readCounter{Store: c.store}
		c.store = rc
		mk := func() {
			s := storetest.CreateSession(t, rc, "dev")
			require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
			storetest.Close(t, rc, s.ID, "done")
		}
		for range 30 {
			mk()
		}
		c.scanSessions(ctx)
		for range 3 {
			mk()
		}
		gets0, lists0 := rc.gets.Load(), rc.lists.Load()
		c.scanSessions(ctx)
		assert.Equal(t, int64(3), rc.gets.Load()-gets0, "one Get per new directory")
		assert.Equal(t, int64(1), rc.lists.Load()-lists0, "only list_open")
		assert.Equal(t, int64(1), rc.closedReads.Load(), "ClosedSessions ran on the first scan only")
	})
}

// TestScanSessionsBackfillEnded (#1361): the first scan fills Ended on
// closed sessions without it, leaves filled/running/open sessions alone,
// and skips ClosedSessions on later scans.
func TestScanSessionsBackfillEnded(t *testing.T) {
	t.Parallel()
	c, _, _ := sessionScanController(t, "")
	ctx := t.Context()
	rc := &readCounter{Store: c.store}
	c.store = rc
	mk := func(fields string, closeIt bool) string {
		t.Helper()
		s := storetest.CreateTicket(t, rc, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(fields)})
		require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
		if closeIt {
			storetest.Close(t, rc, s.ID, "done")
		}
		return s.ID
	}
	filled := mk(`{"agent":"fake","ended":{"host_pid":99}}`, true)
	bare := mk(`{"agent":"fake"}`, true)
	running := mk(`{"agent":"fake"}`, true)
	open := mk(`{"agent":"fake"}`, false)
	c.hostAlive = func(dir string) bool { return dir == c.root.SessionDir(running) }

	ended := func(id string) *domain.SessionEnded {
		t.Helper()
		tk := storetest.Get(t, rc, id)
		f, err := domain.DecodeFields[domain.SessionFields](tk)
		require.NoError(t, err)
		return f.Ended
	}
	c.scanSessions(ctx)
	if e := ended(filled); assert.NotNil(t, e) {
		assert.Equal(t, 99, e.HostPid, "an existing Ended is not rewritten")
	}
	assert.NotNil(t, ended(bare), "a closed session without Ended is filled")
	assert.Nil(t, ended(running), "a running host is filled once it is reaped")
	assert.Nil(t, ended(open), "an open session is not touched")
	assert.Equal(t, []string{running}, c.scannedOrphans(ctx, nil))
	assert.Equal(t, int64(1), rc.closedReads.Load())

	c.scanSessions(ctx)
	assert.Equal(t, int64(1), rc.closedReads.Load(), "no closed read once Ended is filled")
}

// Opt-in timing harness for scan_sessions (#1360).
const (
	scanDBEnv       = "JOBSHOP_SCAN_DB"
	scanSessionsEnv = "JOBSHOP_SCAN_SESSIONS"
	scanRunsEnv     = "JOBSHOP_SCAN_RUNS"
	defaultScanRuns = 4
)

type timedStore struct {
	store.Store
	mu    sync.Mutex
	calls []string
}

func (s *timedStore) note(name string, start time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, fmt.Sprintf("%s %s", name, time.Since(start).Round(time.Microsecond)))
}

func (s *timedStore) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.calls
	s.calls = nil
	return out
}

func (s *timedStore) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	defer s.note("List", time.Now())
	return s.Store.List(ctx, f)
}

func (s *timedStore) Get(ctx context.Context, id string) (domain.Ticket, error) {
	defer s.note("Get", time.Now())
	return s.Store.Get(ctx, id)
}

func (s *timedStore) ClosedSessions(ctx context.Context) ([]store.ClosedSession, error) {
	defer s.note("ClosedSessions", time.Now())
	return s.Store.ClosedSessions(ctx)
}

func dirState(t *testing.T, dir string) (names []string, mtime time.Time) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, e := range entries {
		names = append(names, e.Name())
	}
	fi, err := os.Stat(dir)
	require.NoError(t, err)
	return names, fi.ModTime()
}

func runScanTiming(t *testing.T, dbPath, sessionsDir string, runs int, out io.Writer) {
	t.Helper()
	ctx := t.Context()
	before, beforeMod := dirState(t, sessionsDir)

	rootDir := t.TempDir()
	require.NoError(t, os.Symlink(sessionsDir, filepath.Join(rootDir, "sessions")))
	st, err := sqlite.Open(ctx, dbPath, sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	ts := &timedStore{Store: st}
	c := &Controller{
		store:     ts,
		root:      config.Root{Dir: rootDir},
		log:       testutil.DiscardLog(),
		hostAlive: func(string) bool { return false },
	}

	_, _ = fmt.Fprintf(out, "db=%s sessions=%s dirs=%d\n", dbPath, sessionsDir, len(before))
	for i := 1; i <= runs; i++ {
		steps := map[string]time.Duration{}
		start := time.Now()
		last := start
		c.scanSessionsWith(ctx, time.Hour, func(name string) {
			now := time.Now()
			steps[name] = now.Sub(last)
			last = now
		})
		total := time.Since(start)
		line := fmt.Sprintf("scan %d:", i)
		for _, name := range []string{"list_open", "list_closed", "walk", "backfill"} {
			if d, ok := steps[name]; ok {
				line += fmt.Sprintf(" %s=%s", name, d.Round(time.Microsecond))
			} else {
				line += fmt.Sprintf(" %s=-", name)
			}
		}
		line += fmt.Sprintf(" total=%s orphans=%d", total.Round(time.Microsecond), len(c.scannedOrphans(ctx, nil)))
		_, _ = fmt.Fprintln(out, line)
		_, _ = fmt.Fprintf(out, "  store: %s\n", strings.Join(ts.take(), ", "))
	}

	after, afterMod := dirState(t, sessionsDir)
	assert.Equal(t, before, after, "the scan must not add or remove session directories")
	assert.True(t, beforeMod.Equal(afterMod), "the scan must not write to the sessions directory")
}

func TestScanTimingHarness(t *testing.T) {
	dbPath, sessionsDir := os.Getenv(scanDBEnv), os.Getenv(scanSessionsEnv)
	if dbPath == "" || sessionsDir == "" {
		t.Skipf("set %s (a copy of jobshop.db) and %s to time the session scan", scanDBEnv, scanSessionsEnv)
	}
	runs := defaultScanRuns
	if v := os.Getenv(scanRunsEnv); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(t, err, scanRunsEnv)
		runs = n
	}
	var out strings.Builder
	runScanTiming(t, dbPath, sessionsDir, runs, &out)
	t.Log("\n" + out.String())
}

func TestScanTimingHarnessFixture(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db")
	st, err := sqlite.Open(t.Context(), dbPath, sqlite.Options{})
	require.NoError(t, err)
	for range 3 {
		s := storetest.CreateSession(t, st, "dev")
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "sessions", s.ID), 0o700))
		storetest.Close(t, st, s.ID, "done")
	}
	require.NoError(t, st.Close())

	var out strings.Builder
	runScanTiming(t, dbPath, filepath.Join(dir, "sessions"), 3, &out)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 1+3*2, out.String())
	assert.Contains(t, lines[0], "dirs=3")
	for _, name := range []string{"list_open=", "list_closed=", "walk=", "backfill=", "total="} {
		assert.Contains(t, lines[1], name, "the first scan runs every substep")
	}
	assert.Contains(t, lines[3], "list_closed=-", "list_closed does not run once Ended is filled")
	assert.Contains(t, lines[3], "backfill=-")
	assert.Contains(t, lines[2], "List ")
}

// TestScanSessionsSlowEvidence (#1535): with a tick probe, a slow scan also
// logs the slow tick evidence (hints, writer holders); a fast one logs nothing.
func TestScanSessionsSlowEvidence(t *testing.T) {
	t.Parallel()
	c, clk, logBuf := sessionScanController(t, "")
	c.probe = tickprobe.New(time.Second, filepath.Join(t.TempDir(), "db"), nil)
	c.scanSessions(t.Context())
	assert.NotContains(t, logBuf.String(), "slow scan_sessions")

	c.scanHook = func(name string) {
		if name == "walk" {
			clk.advance(31 * time.Second)
		}
	}
	c.scanSessions(t.Context())
	out := logBuf.String()
	assert.Contains(t, out, "slow scan_sessions")
	assert.Contains(t, out, "walk_seconds=31")
	assert.Contains(t, out, "hints=")
	assert.Contains(t, out, "gc_cycles=")
	// Host-wide load (#1542); the probe reads the real /proc here.
	if _, err := os.Stat("/proc/loadavg"); err == nil {
		assert.Contains(t, out, "host_loadavg=")
	}
}

// TestScanSessionsRestartSkipsDead (#1540): after a restart (a fresh
// scanState) the first scan does not probe closed sessions already known
// dead, but still finds a live host, a reopened session and a host that
// started after the marker was written.
func TestScanSessionsRestartSkipsDead(t *testing.T) {
	t.Parallel()
	c, _, _ := sessionScanController(t, "")
	ctx := t.Context()
	const n = 30
	var dead []string
	for range n {
		s := storetest.CreateSession(t, c.store, "dev")
		require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
		storetest.Close(t, c.store, s.ID, "done")
		dead = append(dead, s.ID)
	}
	var mu sync.Mutex
	probed := map[string]bool{}
	c.hostAlive = func(dir string) bool {
		mu.Lock()
		defer mu.Unlock()
		probed[filepath.Base(dir)] = true
		return false
	}
	c.scanSessions(ctx)
	require.Len(t, probed, n, "the first scan probes every directory")
	for _, id := range dead {
		assert.FileExists(t, filepath.Join(c.root.SessionDir(id), deadMarkerFile))
	}

	restart := func() {
		c.super.scan = scanState{}
		clear(probed)
	}

	restart()
	c.scanSessions(ctx)
	assert.Empty(t, probed, "known dead directories are not probed after a restart")
	assert.Empty(t, c.scannedOrphans(ctx, nil))

	// A reopened session: its marker goes and it is open, not an orphan.
	reopened := dead[0]
	_, err := store.Reopen(ctx, c.store, "controller", reopened)
	require.NoError(t, err)
	restart()
	c.scanSessions(ctx)
	assert.NoFileExists(t, filepath.Join(c.root.SessionDir(reopened), deadMarkerFile))
	assert.Empty(t, probed)

	// It closes again with a live host: probed again and found.
	storetest.Close(t, c.store, reopened, "done")
	c.hostAlive = func(dir string) bool { return filepath.Base(dir) == reopened }
	restart()
	c.scanSessions(ctx)
	assert.Equal(t, []string{reopened}, c.scannedOrphans(ctx, nil))

	// A host that starts in a dead directory removes its marker (spawnHost).
	started := dead[1]
	c.forgetDead(started)
	c.hostAlive = func(dir string) bool { return filepath.Base(dir) == started }
	restart()
	c.scanSessions(ctx)
	assert.ElementsMatch(t, []string{started}, c.scannedOrphans(ctx, nil))
}
