package sessionmanager_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func scanManager(t *testing.T, pruneAfter string) (*sessionmanager.Manager, store.Store, *clock.Fake, *config.Config, *lockedBuf) {
	t.Helper()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	cfg := &config.Config{
		Projects: map[string]config.Project{"js": {}},
		Agents:   map[string]config.Agent{"fake": {Command: "/bin/false"}},
		Pools:    map[string]config.Pool{"dev": {Agent: "fake", Dir: dir}},
		Sessions: config.Sessions{PruneAfter: pruneAfter},
	}
	var logBuf lockedBuf
	var gitMu sync.Mutex
	m := &sessionmanager.Manager{
		Super:     sessionmanager.NewSupervisor(),
		Store:     sessionmanager.BindStore(st),
		Root:      config.Root{Dir: dir},
		Config:    func() *config.Config { return cfg },
		Clock:     clk,
		Log:       slog.New(slog.NewTextHandler(&logBuf, nil)),
		GitMu:     &gitMu,
		HostAlive: func(string) bool { return false },
	}
	return m, st, clk, cfg, &logBuf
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
		out = append(out, e.Name())
	}
	return out
}

// TestBackfillEnded (JOB-32): sessions closed before Ended existed get it
// from their directory on a scan pass.
func TestBackfillEnded(t *testing.T) {
	t.Parallel()
	m, st, _, _, _ := scanManager(t, "")
	ctx := t.Context()
	sess := storetest.CreateSession(t, st, "dev")
	dir := m.Root.SessionDir(sess.ID)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	testutil.WriteText(t, filepath.Join(dir, host.ExitFile), `{"reason":"old exit"}`)
	storetest.Close(t, st, sess.ID, "done")

	m.ScanSessions(ctx, 30*time.Second, nil)
	got := storetest.Get(t, st, sess.ID)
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
	m, st, clk, cfg, _ := scanManager(t, "7d")
	ctx := t.Context()

	mk := func(closed bool) domain.Ticket {
		s := storetest.CreateSession(t, st, "dev")
		pruneFixture(t, m.Root, s.ID)
		if closed {
			storetest.Close(t, st, s.ID, "done")
		}
		return s
	}
	old := mk(true)
	oldLive := mk(true)
	open := mk(false)
	clk.Advance(10 * 24 * time.Hour)
	young := mk(true)
	pruneFixture(t, m.Root, "js-s-noticket")

	pass := func() {
		m.ScanSessions(ctx, 30*time.Second, nil)
		m.PruneSessions(ctx, cfg)
	}

	// A host starts between scan and prune: prune rechecks it and forgets dead cache.
	m.HostAlive = func(string) bool { return false }
	m.ScanSessions(ctx, 30*time.Second, nil)
	m.HostAlive = func(dir string) bool { return filepath.Base(dir) == oldLive.ID }
	m.PruneSessions(ctx, cfg)
	assert.ElementsMatch(t, []string{"exit.json", "journal.idx", "journal.ndjson", "spec.json"}, dirFiles(t, m.Root.SessionDir(old.ID)))
	for _, id := range []string{oldLive.ID, open.ID, young.ID, "js-s-noticket"} {
		assert.Len(t, dirFiles(t, m.Root.SessionDir(id)), 8, "%s is kept whole", id)
	}

	pass()
	assert.Equal(t, []string{oldLive.ID}, m.SessionScanner().ScannedOrphans(ctx, nil))
	assert.Len(t, dirFiles(t, m.Root.SessionDir(oldLive.ID)), 8)

	// The live host stops: it is dead and old, so it goes on the next pass.
	m.HostAlive = func(string) bool { return false }
	pass()
	assert.Len(t, dirFiles(t, m.Root.SessionDir(oldLive.ID)), 4)
	assert.Len(t, dirFiles(t, m.Root.SessionDir(young.ID)), 8)

	// The young one ages past the limit.
	clk.Advance(8 * 24 * time.Hour)
	pass()
	assert.Len(t, dirFiles(t, m.Root.SessionDir(young.ID)), 4)
	assert.Len(t, dirFiles(t, m.Root.SessionDir(open.ID)), 8, "an open ticket is never pruned")
	assert.Len(t, dirFiles(t, m.Root.SessionDir("js-s-noticket")), 8, "no ticket, no prune")
}

// TestPruneSessionsOffByDefault: without sessions.prune_after nothing is
// removed, however old the session.
func TestPruneSessionsOffByDefault(t *testing.T) {
	t.Parallel()
	m, st, clk, cfg, _ := scanManager(t, "")
	ctx := t.Context()
	s := storetest.CreateSession(t, st, "dev")
	pruneFixture(t, m.Root, s.ID)
	storetest.Close(t, st, s.ID, "done")
	clk.Advance(400 * 24 * time.Hour)

	m.ScanSessions(ctx, 30*time.Second, nil)
	m.PruneSessions(ctx, cfg)
	assert.Len(t, dirFiles(t, m.Root.SessionDir(s.ID)), 8)
}

// TestPruneSessionsReopened: a closed session that is reopened after it was
// found dead is no longer a candidate.
func TestPruneSessionsReopened(t *testing.T) {
	t.Parallel()
	m, st, clk, cfg, _ := scanManager(t, "7d")
	ctx := t.Context()
	s := storetest.CreateSession(t, st, "dev")
	pruneFixture(t, m.Root, s.ID)
	storetest.Close(t, st, s.ID, "done")
	m.ScanSessions(ctx, 30*time.Second, nil)

	_, err := store.Reopen(ctx, st, "controller", s.ID)
	require.NoError(t, err)
	clk.Advance(30 * 24 * time.Hour)
	m.PruneSessions(ctx, cfg)
	assert.Len(t, dirFiles(t, m.Root.SessionDir(s.ID)), 8, "reopened: kept")
	m.ScanSessions(ctx, 30*time.Second, nil)
	m.PruneSessions(ctx, cfg)
	assert.Len(t, dirFiles(t, m.Root.SessionDir(s.ID)), 8, "reopened: kept")

	// After the next close the old dead-host result must not hide a live host.
	storetest.Close(t, st, s.ID, "done")
	m.HostAlive = func(string) bool { return true }
	m.ScanSessions(ctx, 30*time.Second, nil)
	assert.Equal(t, []string{s.ID}, m.SessionScanner().ScannedOrphans(ctx, nil))
}

// TestScanSessionsSlowSubstep (JOB-221): a scan at or over the threshold
// logs "slow scan_sessions" with substep times; a fast scan logs nothing.
func TestScanSessionsSlowSubstep(t *testing.T) {
	t.Parallel()
	m, _, clk, _, logBuf := scanManager(t, "")
	m.ScanSessions(t.Context(), 30*time.Second, nil)
	assert.NotContains(t, logBuf.String(), "slow scan_sessions")

	require.NoError(t, os.MkdirAll(m.Root.SessionDir("js-s-old"), 0o700))
	m.ScanSessions(t.Context(), 30*time.Second, func(name string) {
		if name == "walk" {
			clk.Advance(31 * time.Second)
		}
	})
	out := logBuf.String()
	assert.Contains(t, out, "slow scan_sessions")
	assert.Contains(t, out, "walk_seconds=31")
	assert.Contains(t, out, "list_open_seconds=0")
	assert.Contains(t, out, "dirs=1")
	assert.Contains(t, out, "seconds=31.000")
}

// TestScanSessionsSkipsDeadClosed (#1311): a closed dead session is probed
// once; live orphans and ticketless dirs are probed on every scan.
func TestScanSessionsSkipsDeadClosed(t *testing.T) {
	t.Parallel()
	m, st, _, _, _ := scanManager(t, "")
	ctx := t.Context()

	mk := func() domain.Ticket {
		s := storetest.CreateSession(t, st, "dev")
		require.NoError(t, os.MkdirAll(m.Root.SessionDir(s.ID), 0o700))
		return s
	}
	const dead = 5
	for range dead {
		storetest.Close(t, st, mk().ID, "done")
	}
	live := mk()
	storetest.Close(t, st, live.ID, "done")
	open := mk()
	require.NoError(t, os.MkdirAll(m.Root.SessionDir("js-s-noticket"), 0o700))

	alive := map[string]bool{live.ID: true}
	probes := map[string]int{}
	m.HostAlive = func(dir string) bool {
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

	m.ScanSessions(ctx, 30*time.Second, nil)
	assert.Equal(t, dead+2, total(), "first scan probes every directory but the open session")
	assert.Zero(t, probes[open.ID])
	ids := m.SessionScanner().ScannedOrphans(ctx, nil)
	require.Equal(t, []string{live.ID}, ids, "closed ticket with a live host is an orphan")
	ids[0] = "changed"
	assert.Equal(t, []string{live.ID}, m.SessionScanner().ScannedOrphans(ctx, nil), "readers cannot change the published scan")

	clear(probes)
	fresh := mk()
	storetest.Close(t, st, fresh.ID, "done")
	m.ScanSessions(ctx, 30*time.Second, nil)
	assert.Equal(t, 3, total(), "second scan probes the live host, the ticketless dir and the new dir")
	assert.Equal(t, 1, probes[live.ID])
	assert.Equal(t, 1, probes[fresh.ID])
	assert.Equal(t, []string{live.ID}, m.SessionScanner().ScannedOrphans(ctx, nil))

	alive[live.ID] = false
	clear(probes)
	m.ScanSessions(ctx, 30*time.Second, nil)
	assert.Empty(t, m.SessionScanner().ScannedOrphans(ctx, nil), "the stopped host is no longer an orphan")
	clear(probes)
	m.ScanSessions(ctx, 30*time.Second, nil)
	assert.Equal(t, 1, total(), "only the ticketless dir is probed once the live host is cached dead")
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
		m, st, _, _, _ := scanManager(t, "")
		ctx := t.Context()
		rc := &readCounter{Store: st}
		m.Store = sessionmanager.BindStore(rc)
		for range dirs {
			s := storetest.CreateSession(t, rc, "dev")
			require.NoError(t, os.MkdirAll(m.Root.SessionDir(s.ID), 0o700))
			storetest.Close(t, rc, s.ID, "done")
		}
		var gets0 int64
		lists0 := rc.lists.Load()
		m.ScanSessions(ctx, 30*time.Second, func(name string) {
			switch name {
			case "list_closed":
				gets0 = rc.gets.Load()
			case "walk":
				gets = rc.gets.Load() - gets0
			}
		})
		lists = rc.lists.Load() - lists0
		m.HostAlive = func(dir string) bool {
			t.Errorf("unexpected second probe of %s", dir)
			return false
		}
		m.SessionScanner().Orphans(ctx, nil)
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
		m, st, _, _, _ := scanManager(t, "")
		ctx := t.Context()
		rc := &readCounter{Store: st}
		m.Store = sessionmanager.BindStore(rc)
		mk := func() {
			s := storetest.CreateSession(t, rc, "dev")
			require.NoError(t, os.MkdirAll(m.Root.SessionDir(s.ID), 0o700))
			storetest.Close(t, rc, s.ID, "done")
		}
		for range 30 {
			mk()
		}
		m.ScanSessions(ctx, 30*time.Second, nil)
		for range 3 {
			mk()
		}
		gets0, lists0 := rc.gets.Load(), rc.lists.Load()
		m.ScanSessions(ctx, 30*time.Second, nil)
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
	m, st, _, _, _ := scanManager(t, "")
	ctx := t.Context()
	rc := &readCounter{Store: st}
	m.Store = sessionmanager.BindStore(rc)
	mk := func(fields string, closeIt bool) string {
		t.Helper()
		s := storetest.CreateTicket(t, rc, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(fields)})
		require.NoError(t, os.MkdirAll(m.Root.SessionDir(s.ID), 0o700))
		if closeIt {
			storetest.Close(t, rc, s.ID, "done")
		}
		return s.ID
	}
	filled := mk(`{"agent":"fake","ended":{"host_pid":99}}`, true)
	bare := mk(`{"agent":"fake"}`, true)
	running := mk(`{"agent":"fake"}`, true)
	open := mk(`{"agent":"fake"}`, false)
	m.HostAlive = func(dir string) bool { return dir == m.Root.SessionDir(running) }

	ended := func(id string) *domain.SessionEnded {
		t.Helper()
		tk := storetest.Get(t, rc, id)
		f, err := domain.DecodeFields[domain.SessionFields](tk)
		require.NoError(t, err)
		return f.Ended
	}
	m.ScanSessions(ctx, 30*time.Second, nil)
	if e := ended(filled); assert.NotNil(t, e) {
		assert.Equal(t, 99, e.HostPid, "an existing Ended is not rewritten")
	}
	assert.NotNil(t, ended(bare), "a closed session without Ended is filled")
	assert.Nil(t, ended(running), "a running host is filled once it is reaped")
	assert.Nil(t, ended(open), "an open session is not touched")
	assert.Equal(t, []string{running}, m.SessionScanner().ScannedOrphans(ctx, nil))
	assert.Equal(t, int64(1), rc.closedReads.Load())

	m.ScanSessions(ctx, 30*time.Second, nil)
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
	m := &sessionmanager.Manager{
		Super:     sessionmanager.NewSupervisor(),
		Store:     sessionmanager.BindStore(ts),
		Root:      config.Root{Dir: rootDir},
		Clock:     clock.Real{},
		Log:       testutil.DiscardLog(),
		HostAlive: func(string) bool { return false },
	}

	_, _ = fmt.Fprintf(out, "db=%s sessions=%s dirs=%d\n", dbPath, sessionsDir, len(before))
	for i := 1; i <= runs; i++ {
		steps := map[string]time.Duration{}
		start := time.Now()
		last := start
		m.ScanSessions(ctx, time.Hour, func(name string) {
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
		line += fmt.Sprintf(" total=%s orphans=%d", total.Round(time.Microsecond), len(m.SessionScanner().ScannedOrphans(ctx, nil)))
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
