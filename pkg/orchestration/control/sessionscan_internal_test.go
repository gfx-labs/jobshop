package control

import (
	"context"
	"encoding/json"
	"errors"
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

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
)

// TestScanSessionsOffTick (JOB-221): scan_sessions walks every session
// directory and reads journal tails; it runs as a housekeeping step, not
// under tickMu, so a slow scan cannot hold up the supervisor pass.
func TestScanSessionsOffTick(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, _ := offTickController(t, quietYAML, &log)
	c.tracer = noop.NewTracerProvider().Tracer("test")
	c.tickSteps = map[string]float64{}
	c.ctx = t.Context()
	var scans int
	c.scanHook = func(name string) {
		if name == "list_open" {
			scans++
		}
	}

	c.tick()
	assert.Zero(t, scans, "a tick does not scan")
	_, ok := c.tickSteps["scan_sessions"]
	assert.False(t, ok, "scan_sessions is not a tick step")

	c.housekeeping()
	assert.Equal(t, 1, scans, "housekeeping scans")
}

// TestScanSessionsSlowSubstep (JOB-221): a scan at or over the slow tick
// threshold logs "slow scan_sessions" with the time of each substep and
// the slowest session directory, so the cause of a slow scan is in the
// record. The fake clock moves inside the walk; nothing sleeps.
func TestScanSessionsSlowSubstep(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, clk, _ := offTickController(t, quietYAML, &log)
	c.ctx = t.Context()
	require.NoError(t, os.MkdirAll(c.root.SessionDir("js-s-old"), 0o700))
	c.scanHook = func(name string) {
		if name == "walk" {
			clk.advance(31 * time.Second)
		}
	}

	c.scanSessions(t.Context())
	out := log.String()
	assert.Contains(t, out, "slow scan_sessions")
	assert.Contains(t, out, "walk_seconds=31")
	assert.Contains(t, out, "list_open_seconds=0")
	assert.Contains(t, out, "dirs=1")
	assert.Contains(t, out, "seconds=31.000")
}

// TestScanSessionsQuiet: a fast scan logs nothing.
func TestScanSessionsQuiet(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, _ := offTickController(t, quietYAML, &log)
	c.ctx = t.Context()
	c.scanSessions(t.Context())
	assert.NotContains(t, log.String(), "slow scan_sessions")
}

// TestScanSessionsSkipsDeadClosed (#1311): a session directory whose
// ticket is closed and host dead is probed once; the second scan probes
// only new directories. A closed session whose host still runs, and a
// directory with no ticket, are probed on every scan, and the live host
// is reported as an orphan until it stops.
func TestScanSessionsSkipsDeadClosed(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, _ := offTickController(t, quietYAML, &log)
	c.ctx = t.Context()
	ctx := t.Context()

	mk := func() domain.Ticket {
		s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
		require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
		return s
	}
	closeIt := func(s domain.Ticket) {
		_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
		require.NoError(t, err)
	}
	const dead = 5
	for range dead {
		closeIt(mk())
	}
	live := mk()
	closeIt(live)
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
	assert.Equal(t, []string{live.ID}, c.scannedOrphans(ctx, nil), "closed ticket with a live host is an orphan")

	clear(probes)
	fresh := mk()
	closeIt(fresh)
	c.scanSessions(ctx)
	assert.Equal(t, 3, total(), "second scan probes the live host, the ticketless dir and the new dir")
	assert.Equal(t, 1, probes[live.ID])
	assert.Equal(t, 1, probes[fresh.ID])
	assert.Equal(t, []string{live.ID}, c.scannedOrphans(ctx, nil))

	alive[live.ID] = false
	clear(probes)
	c.scanSessions(ctx)
	assert.Empty(t, c.scannedOrphans(ctx, nil), "the stopped host is no longer an orphan")
	clear(probes)
	c.scanSessions(ctx)
	assert.Equal(t, 1, total(), "only the ticketless dir is probed once the live host is cached dead")
}

// readCounter counts the store reads of a scan: Get, List and
// ClosedSessions calls.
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

// TestScanSessionsFirstScanReadsOnce (#1345): the first scan after a start
// has a directory for every session ever made, nearly all closed with a
// dead host. It used to read one ticket per directory (N Gets). It now
// reads the closed tickets in one List, shared with the Ended backfill, so
// the walk makes no Get and the reads do not grow with N. Once Ended is
// filled, a scan with a few new directories keeps its per-directory Get
// and does not list the closed tickets again.
func TestScanSessionsFirstScanReadsOnce(t *testing.T) {
	t.Parallel()
	walkReads := func(t *testing.T, dirs int) (gets, lists int64) {
		t.Helper()
		var log lockedBuf
		c, _, _ := offTickController(t, quietYAML, &log)
		c.ctx = t.Context()
		ctx := t.Context()
		rc := &readCounter{Store: c.store}
		c.store = rc
		for range dirs {
			s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
			require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
			_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
			require.NoError(t, err)
		}
		c.hostAlive = func(string) bool { return false }
		var gets0 int64
		c.scanHook = func(name string) {
			switch name {
			case "list_closed":
				gets0 = rc.gets.Load()
			case "walk":
				gets = rc.gets.Load() - gets0
			}
		}
		lists0 := rc.lists.Load()
		c.scanSessions(ctx)
		lists = rc.lists.Load() - lists0
		assert.Equal(t, dirs, len(c.sessDead), "every closed dead directory is cached")
		return gets, lists
	}
	g1, l1 := walkReads(t, 20)
	g2, l2 := walkReads(t, 90)
	assert.Zero(t, g1, "walk of 20 directories: before #1345 this was 20 Gets")
	assert.Zero(t, g2, "walk of 90 directories: before #1345 this was 90 Gets")
	assert.Equal(t, int64(1), l1, "list_open only: the closed read is ClosedSessions, not a List of tickets (#1361)")
	assert.Equal(t, l1, l2, "list calls do not grow with the directory count")

	t.Run("steady state", func(t *testing.T) {
		t.Parallel()
		var log lockedBuf
		c, _, _ := offTickController(t, quietYAML, &log)
		c.ctx = t.Context()
		ctx := t.Context()
		rc := &readCounter{Store: c.store}
		c.store = rc
		c.hostAlive = func(string) bool { return false }
		mk := func() {
			s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
			require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
			_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
			require.NoError(t, err)
		}
		for range 30 {
			mk()
		}
		c.scanSessions(ctx)
		require.True(t, c.endedFilled)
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

// TestScanSessionsBackfillEnded (#1361): the first scan fills Ended on a
// closed session without it, leaves one that has it, leaves one whose
// host still runs, and ignores open sessions; a later scan reads no
// closed sessions. The closed read is ids and an ended flag, so this pins
// that the flag matches fields.ended.
func TestScanSessionsBackfillEnded(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, _ := offTickController(t, quietYAML, &log)
	c.ctx = t.Context()
	ctx := t.Context()
	rc := &readCounter{Store: c.store}
	c.store = rc
	mk := func(fields string, closeIt bool) string {
		t.Helper()
		s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(fields)})
		require.NoError(t, os.MkdirAll(c.root.SessionDir(s.ID), 0o700))
		if closeIt {
			_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
			require.NoError(t, err)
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
		tk, err := c.store.Get(ctx, id)
		require.NoError(t, err)
		f, err := domain.DecodeFields[domain.SessionFields](tk)
		require.NoError(t, err)
		return f.Ended
	}
	c.scanSessions(ctx)
	require.True(t, c.endedFilled)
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

// TestScanSessionsParallelProbe (#1354): a walk with many directories to
// probe overlaps the probes, but still reports each directory once, in
// directory order, with the same orphans as a sequential walk. The first
// probe waits for a second one to start, so a sequential walk would hang.
func TestScanSessionsParallelProbe(t *testing.T) {
	t.Parallel()
	var log lockedBuf
	c, _, _ := offTickController(t, quietYAML, &log)
	c.ctx = t.Context()
	n := parallelProbeMin * 3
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
	got := c.orphansWith(t.Context(), nil, c.newClosedSessions(), func(id string, _ time.Duration) { seen = append(seen, id) })
	assert.Equal(t, live, got, "orphans keep directory order")
	assert.Equal(t, ids, seen, "each reports every directory once, in order")
	for _, id := range ids {
		assert.Equal(t, 1, probes[id], id)
	}
}

// Opt-in timing harness for scan_sessions (#1360). See
// docs/notes/1360-scan-timing-harness.md. It reads real wall time on
// purpose and asserts nothing about it, so it is not a CI test unless the
// environment names a database copy.
const (
	scanDBEnv       = "JOBSHOP_SCAN_DB"
	scanSessionsEnv = "JOBSHOP_SCAN_SESSIONS"
	scanRunsEnv     = "JOBSHOP_SCAN_RUNS"
	defaultScanRuns = 4
)

// timedStore records the duration of each List and Get, so a slow
// substep can be traced to one query.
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

// dirState is what a scan must not change in the sessions directory.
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

// runScanTiming opens the database at dbPath (it migrates and, through the
// Ended backfill, writes to it: pass a copy) on a controller whose
// sessions directory is sessionsDir, runs scanSessions runs times on the
// real clock and writes the wall time of each substep per scan to out.
// sessionsDir is only read: the controller root is a temp dir holding a
// symlink to it.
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
		root: config.Root{Dir: rootDir}, store: ts, log: slog.New(slog.DiscardHandler),
		sessions: map[string]context.CancelFunc{}, runners: map[string]*runner{},
		drained: map[string]bool{}, poolCrashLog: map[string][]time.Time{}, poolPausedUntil: map[string]time.Time{},
	}
	c.ctx = ctx

	_, _ = fmt.Fprintf(out, "db=%s sessions=%s dirs=%d\n", dbPath, sessionsDir, len(before))
	for i := 1; i <= runs; i++ {
		steps := map[string]time.Duration{}
		start := time.Now()
		last := start
		c.scanHook = func(name string) {
			now := time.Now()
			steps[name] = now.Sub(last)
			last = now
		}
		c.scanSessions(ctx)
		total := time.Since(start)
		line := fmt.Sprintf("scan %d:", i)
		for _, name := range []string{"list_open", "list_closed", "walk", "backfill"} {
			if d, ok := steps[name]; ok {
				line += fmt.Sprintf(" %s=%s", name, d.Round(time.Microsecond))
			} else {
				line += fmt.Sprintf(" %s=-", name) // the substep did not run in this scan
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

// TestScanTimingHarness times scanSessions on a copy of a real database
// and session directory. It skips unless JOBSHOP_SCAN_DB and
// JOBSHOP_SCAN_SESSIONS are set; run it with -v -count=1 to see the output.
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

// TestScanTimingHarnessFixture runs the harness on a small generated
// database and directory: it prints every substep for each scan, and
// leaves the sessions directory as it found it.
func TestScanTimingHarnessFixture(t *testing.T) {
	t.Parallel()
	c, _, dir := scanControllerYAML(t, quietYAML)
	ctx := t.Context()
	for range 3 {
		s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: []byte(`{"agent":"fake"}`)})
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "sessions", s.ID), 0o700))
		_, err := store.Close(ctx, c.store, "controller", s.ID, nil, "done")
		require.NoError(t, err)
	}
	require.NoError(t, c.store.(interface{ Close() error }).Close())

	var out strings.Builder
	runScanTiming(t, filepath.Join(dir, "db"), filepath.Join(dir, "sessions"), 3, &out)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 1+3*2, out.String())
	assert.Contains(t, lines[0], "dirs=3")
	for _, name := range []string{"list_open=", "list_closed=", "walk=", "backfill=", "total="} {
		assert.Contains(t, lines[1], name, "the first scan runs every substep")
	}
	assert.Contains(t, lines[1], "list_closed=")
	assert.Contains(t, lines[3], "list_closed=-", "list_closed does not run once Ended is filled")
	assert.Contains(t, lines[3], "backfill=-")
	assert.Contains(t, lines[2], "List ")
}

func (s *timedStore) ClosedSessions(ctx context.Context) ([]store.ClosedSession, error) {
	defer s.note("ClosedSessions", time.Now())
	return s.Store.ClosedSessions(ctx)
}

type parkedReadCounter struct {
	store.Store
	batch, point int
	batchErr     bool
}

func (s *parkedReadCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if f.Ready && len(f.Holders) != 0 {
		s.batch++
		if s.batchErr {
			return nil, errors.New("batch unavailable")
		}
	}
	if f.Ready && f.Holder != "" {
		s.point++
	}
	return s.Store.List(ctx, f)
}

func TestReadyParkedBatchesKeepFirstMatch(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c, clock, _ := subController(t)
	var parked []parkedSession
	for i := range 33 {
		id := "p" + strconv.Itoa(i)
		parked = append(parked, parkedSession{ID: id})
	}
	mk := func(holder string, priority int, delay time.Duration) domain.Ticket {
		clock.advance(time.Second)
		ticket, err := store.Create(ctx, c.store, "controller", store.NewTicket{Project: "js", Kind: domain.KindTask, Title: "test", Pool: "dev", Holder: holder, Priority: &priority, DeferUntil: clock.now().Add(delay)})
		require.NoError(t, err)
		return ticket
	}
	mk("p0", 4, 0)
	mk("p0", 1, time.Hour) // ineligible despite its priority
	top := mk("p0", 2, 0)
	last := mk("p32", 3, 0)
	mk("", 1, 0) // an unassigned ready ticket is not a resume candidate
	s := &parkedReadCounter{Store: c.store}
	c.store = s
	want := []readyParked{{parked[0], top.UpdatedAt.UnixNano()}, {parked[32], last.UpdatedAt.UnixNano()}}
	assert.Equal(t, want, c.readyParked(ctx, "js", parked))
	assert.Equal(t, 1, s.batch)
	assert.Equal(t, 1, s.point)
	s.batchErr, s.batch, s.point = true, 0, 0
	assert.Equal(t, want, c.readyParked(ctx, "js", parked))
	assert.Equal(t, 1, s.batch)
	assert.Equal(t, 33, s.point)
}

const suspendedYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q, max_sessions: 1}
`

// TestSuspendedSessionsTakeNoSlot (JOB-189): a suspended session of any
// kind, not only a parked one, counts against neither the pool's human
// slot (chat.go) nor the pre-start cap (attentionchat.go).
func TestSuspendedSessionsTakeNoSlot(t *testing.T) {
	c, _, _ := scanControllerYAML(t, suspendedYAML)
	ctx := t.Context()
	mk := func(f domain.SessionFields) domain.Ticket {
		f.Agent = "fake"
		b, err := json.Marshal(f)
		require.NoError(t, err)
		tk, err := store.Create(ctx, c.store, "test", store.NewTicket{Project: "js", Kind: domain.KindSession, Title: "s", Pool: "dev", Fields: b})
		require.NoError(t, err)
		return tk
	}
	mk(domain.SessionFields{})
	mk(domain.SessionFields{})
	require.Error(t, c.humanSlot(ctx, c.config(), "dev"), "two live sessions fill max_sessions + 1")

	// A suspended attention chat frees its slot; so does a parked session.
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: "dev"})
	require.NoError(t, err)
	require.Len(t, open, 2)
	require.NoError(t, c.updateSessionFields(ctx, open[0].ID, func(f *domain.SessionFields) { f.Suspended = true }))
	require.NoError(t, c.humanSlot(ctx, c.config(), "dev"), "a suspended chat takes no slot")
	require.NoError(t, c.updateSessionFields(ctx, open[0].ID, func(f *domain.SessionFields) { f.Parked = "t-1" }))
	require.NoError(t, c.humanSlot(ctx, c.config(), "dev"), "nor does a parked session")

	open, err = c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: "dev"})
	require.NoError(t, err)
	assert.Equal(t, 1, countedSessions(open))
}

// TestStaleAttention: an open ticket no pool will claim is listed in
// attention once it is older than attention.orphan_age, with a close
// hint, and only once, also when it is labeled needs-human (#495).
func TestStaleAttention(t *testing.T) {
	t.Parallel()
	c, clk, _ := subController(t)
	ctx := t.Context()
	none := mkTicket(t, c, store.NewTicket{Title: "Self-deploy stalled"})
	gone := mkTicket(t, c, store.NewTicket{Title: "old pool", Pool: "removed"})
	mkTicket(t, c, store.NewTicket{Title: "claimable", Pool: "dev"})
	human := mkTicket(t, c, store.NewTicket{Title: "ask", Labels: []string{needsHumanLabel}})

	stale := func() []rpc.AttentionItem {
		items, err := c.attentionItems(ctx, c.config())
		require.NoError(t, err)
		var out []rpc.AttentionItem
		for _, it := range items {
			if it.Kind == rpc.AttentionStale {
				out = append(out, it)
			}
		}
		return out
	}
	assert.Empty(t, stale(), "younger than the 72h default")

	clk.advance(71 * time.Hour)
	assert.Empty(t, stale(), "still younger than orphan_age")

	clk.advance(2 * time.Hour)
	got := stale()
	require.Len(t, got, 2)
	assert.Equal(t, []string{none.ID, gone.ID}, []string{got[0].ID, got[1].ID})
	assert.Contains(t, got[0].Title, "no claimable pool (no_pool) for 73h0m0s")
	assert.Contains(t, got[0].Title, "jobshop close "+none.ID+" -r cancelled")
	assert.Contains(t, got[1].Title, "(unknown_pool)")
	assert.Len(t, stale(), 2, "a second call lists the same items, not more")

	items, err := c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	n := 0
	for _, it := range items {
		if it.ID == human.ID {
			n++
			assert.Equal(t, rpc.AttentionTicket, it.Kind)
		}
	}
	assert.Equal(t, 1, n, "a needs-human ticket with no pool is listed once")

	c.config().Attention.OrphanAge = "200h"
	assert.Empty(t, stale(), "orphan_age is read from config")
	c.config().Attention.OrphanAge = "off"
	assert.Empty(t, stale())
}
