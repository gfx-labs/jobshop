package control

import (
	"cmp"
	"context"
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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// Opt-in profile of scan evaluation on a copy of a real database (#1412).
// See docs/notes/1412-scan-eval-profile.md. It reads the real clock on
// purpose and asserts nothing about it.
const (
	scanConfigEnv = "JOBSHOP_SCAN_CONFIG"
	scanTicksEnv  = "JOBSHOP_SCAN_TICKS"
	// scanAfterEnv, a duration such as 0s, replaces every signal's after:
	// threshold, so a quiet database still yields findings and the profile
	// shows the per-finding reads.
	scanAfterEnv = "JOBSHOP_SCAN_AFTER"
	defaultTicks = 20
)

// opStat is the work of one kind of store read: how many times it ran,
// how long it took in total and how many rows it returned.
type opStat struct {
	n    int
	took time.Duration
	rows int
}

// countStore counts List, Get and Thread calls by shape, so a tick can
// say which reads it made and what each cost.
type countStore struct {
	store.Store
	mu  sync.Mutex
	ops map[string]*opStat
}

func (s *countStore) note(op string, start time.Time, rows int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ops == nil {
		s.ops = map[string]*opStat{}
	}
	st := s.ops[op]
	if st == nil {
		st = &opStat{}
		s.ops[op] = st
	}
	st.n++
	st.took += time.Since(start)
	st.rows += rows
}

// take returns the counts since the last take and resets them.
func (s *countStore) take() map[string]opStat {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]opStat, len(s.ops))
	for k, v := range s.ops {
		out[k] = *v
	}
	s.ops = nil
	return out
}

// filterShape names the fields of f a query is selected by, not their
// values, so the same query on different ids counts as one shape.
func filterShape(f store.Filter) string {
	var parts []string
	add := func(on bool, name string) {
		if on {
			parts = append(parts, name)
		}
	}
	add(f.Project != "", "project")
	add(f.Kind != "", "kind="+string(f.Kind))
	add(len(f.Kinds) > 0, "kinds")
	add(f.Status != "", "status="+string(f.Status))
	add(len(f.Statuses) > 0, "statuses")
	add(f.Pool != "", "pool")
	add(f.Ready, "ready")
	add(f.Holder != "", "holder")
	add(f.ParentID != "", "parent")
	add(f.Label != "", "label="+f.Label)
	add(f.MetaPack != "", "meta="+f.MetaPack+"."+f.MetaKey)
	for _, m := range f.Meta {
		parts = append(parts, "meta="+m.Pack+"."+m.Key)
	}
	add(f.Workflow != "", "workflow")
	add(f.State != "", "state="+f.State)
	add(f.Limit == store.NoLimit, "nolimit")
	if len(parts) == 0 {
		return "all"
	}
	return strings.Join(parts, " ")
}

func (s *countStore) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	start := time.Now()
	ts, err := s.Store.List(ctx, f)
	s.note("List "+filterShape(f), start, len(ts))
	return ts, err
}

func (s *countStore) Get(ctx context.Context, id string) (domain.Ticket, error) {
	start := time.Now()
	t, err := s.Store.Get(ctx, id)
	s.note("Get", start, 1)
	return t, err
}

func (s *countStore) Thread(ctx context.Context, id string, p store.Parts) (store.Thread, error) {
	start := time.Now()
	th, err := s.Store.Thread(ctx, id, p)
	var parts []string
	if p.Edges {
		parts = append(parts, "edges")
	}
	if p.Comments {
		parts = append(parts, "comments")
	}
	if p.History {
		parts = append(parts, "history")
	}
	s.note("Thread "+strings.Join(parts, "+"), start, len(th.Edges)+len(th.Comments)+len(th.History))
	return th, err
}

// storeOnly are the scan signals that read only the store (and a session
// journal's mtime). The others run a check, a script, Linear or the ingest
// queue, which a profile on a copy must not call.
var storeOnly = map[string]bool{
	config.SignalReadyUnclaimed: true, config.SignalPoolQuarantined: true,
	config.SignalStepIdle: true, config.SignalSessionSilent: true,
	config.SignalNeedsHuman: true, config.SignalBlocked: true,
}

// pct is the p-th percentile (0..1) of sorted d, nearest rank.
func pct(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	i := int(float64(len(d))*p+0.5) - 1
	return d[min(max(i, 0), len(d)-1)]
}

func writeOps(out io.Writer, indent string, ops map[string]opStat, ticks int) {
	keys := make([]string, 0, len(ops))
	for k := range ops {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b string) int { return cmp.Or(cmp.Compare(ops[b].took, ops[a].took), strings.Compare(a, b)) })
	for _, k := range keys {
		o := ops[k]
		_, _ = fmt.Fprintf(out, "%s%-58s calls=%-5d rows=%-7d time=%s\n", indent, k, o.n/ticks, o.rows/ticks, (o.took / time.Duration(ticks)).Round(10*time.Microsecond))
	}
}

// profileScanEval evaluates each scan trigger of c's config ticks times
// through Engine.Info (the read half of a tick: no run starts), keeping
// only the store-only signals, and writes per trigger the p50 and p95 tick
// time, then each signal alone with the store reads it made, averaged per
// tick. c.store is wrapped to count.
func profileScanEval(t *testing.T, c *Controller, ticks int, out io.Writer) {
	t.Helper()
	ctx := t.Context()
	cs := &countStore{Store: c.store}
	c.store = cs
	cfg := c.config()
	eng := c.triggerEngine()

	names := make([]string, 0, len(cfg.Triggers))
	for name, tr := range cfg.Triggers {
		if len(tr.When.Scan) > 0 {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		tr := cfg.Triggers[name]
		var kept []config.ScanSignal
		var skipped []string
		for _, sig := range tr.When.Scan {
			if storeOnly[sig.Signal] && sig.Check == "" && sig.Script == "" {
				if after := os.Getenv(scanAfterEnv); after != "" {
					sig.After = after
				}
				kept = append(kept, sig)
			} else {
				skipped = append(skipped, sig.Signal)
			}
		}
		if len(kept) == 0 {
			_, _ = fmt.Fprintf(out, "trigger %s: no store-only signal, skipped %v\n", name, skipped)
			continue
		}
		tr.When.Scan = kept
		_, _ = fmt.Fprintf(out, "trigger %s: %d signals, workflow %q, skipped %v\n", name, len(kept), tr.ScanWorkflow(), skipped)

		eval := func(tr config.Trigger) (time.Duration, int, string) {
			start := time.Now()
			info, err := eng.Info(ctx, cfg, name, tr)
			took := time.Since(start)
			require.NoError(t, err)
			return took, len(info.Findings), info.Why
		}
		eval(tr) // warm the page cache; not counted
		cs.take()
		var tooks []time.Duration
		findings := 0
		for range ticks {
			took, n, _ := eval(tr)
			tooks = append(tooks, took)
			findings = n
		}
		ops := cs.take()
		slices.Sort(tooks)
		_, _ = fmt.Fprintf(out, "  tick: p50=%s p95=%s max=%s (%d ticks) findings=%d\n",
			pct(tooks, 0.5).Round(10*time.Microsecond), pct(tooks, 0.95).Round(10*time.Microsecond), tooks[len(tooks)-1].Round(10*time.Microsecond), ticks, findings)
		_, _ = fmt.Fprintln(out, "  store reads per tick, slowest first:")
		writeOps(out, "    ", ops, ticks)

		for _, sig := range kept {
			one := tr
			one.When.Scan = []config.ScanSignal{sig}
			var d []time.Duration
			n := 0
			cs.take()
			for range ticks {
				took, f, _ := eval(one)
				d = append(d, took)
				n = f
			}
			sops := cs.take()
			slices.Sort(d)
			_, _ = fmt.Fprintf(out, "  signal %s alone: p50=%s p95=%s findings=%d\n", sig.Signal, pct(d, 0.5).Round(10*time.Microsecond), pct(d, 0.95).Round(10*time.Microsecond), n)
			writeOps(out, "    ", sops, ticks)
		}
	}
}

// openProfileController builds a controller on the store at dbPath with
// the config file at cfgPath (copied into a temp root: the live root is
// never touched) and the sessions directory linked in.
func openProfileController(t *testing.T, dbPath, cfgPath, sessionsDir string) *Controller {
	t.Helper()
	ctx := t.Context()
	rootDir := t.TempDir()
	raw, err := os.ReadFile(cfgPath)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(rootDir, config.FileName), raw, 0o600))
	require.NoError(t, os.Symlink(sessionsDir, filepath.Join(rootDir, "sessions")))
	root := config.Root{Dir: rootDir}
	cfg, err := config.Load(root)
	require.NoError(t, err)
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	live := new(atomic.Pointer[liveConfig])
	live.Store(lc)
	st, err := sqlite.Open(ctx, dbPath, sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	c := &Controller{
		root: root, live: live, store: st, log: slog.New(slog.DiscardHandler),
		sessions: map[string]context.CancelFunc{}, runners: map[string]*runner{},
		drained: map[string]bool{}, poolCrashLog: map[string][]time.Time{}, poolPausedUntil: map[string]time.Time{},
	}
	c.ctx = ctx
	return c
}

// TestScanEvalProfile profiles scan evaluation on a copy of a real
// database. It skips unless JOBSHOP_SCAN_DB, JOBSHOP_SCAN_SESSIONS and
// JOBSHOP_SCAN_CONFIG (a copy of jobshop.yaml) are set; run it with -v
// -count=1 to see the output.
func TestScanEvalProfile(t *testing.T) {
	dbPath, sessionsDir, cfgPath := os.Getenv(scanDBEnv), os.Getenv(scanSessionsEnv), os.Getenv(scanConfigEnv)
	if dbPath == "" || sessionsDir == "" || cfgPath == "" {
		t.Skipf("set %s, %s and %s to profile scan evaluation", scanDBEnv, scanSessionsEnv, scanConfigEnv)
	}
	ticks := defaultTicks
	if v := os.Getenv(scanTicksEnv); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(t, err, scanTicksEnv)
		require.Positive(t, n, scanTicksEnv)
		ticks = n
	}
	c := openProfileController(t, dbPath, cfgPath, sessionsDir)
	var out strings.Builder
	load, _ := os.ReadFile("/proc/loadavg")
	_, _ = fmt.Fprintf(&out, "db=%s loadavg=%s", dbPath, strings.TrimSpace(string(load)))
	_, _ = fmt.Fprintln(&out)
	profileScanEval(t, c, ticks, &out)
	t.Log("\n" + out.String())
}

// TestScanEvalProfileFixture runs the profile on a small generated store:
// it prints the tick time and the reads of each store signal.
func TestScanEvalProfileFixture(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	for range 3 {
		mkTicket(t, c, store.NewTicket{Title: "x", Pool: "dev"})
	}
	var out strings.Builder
	profileScanEval(t, c, 2, &out)
	got := out.String()
	assert.Contains(t, got, "trigger scan: 6 signals")
	assert.Contains(t, got, "skipped [issue_no_run]")
	assert.Contains(t, got, "tick: p50=")
	assert.Contains(t, got, "signal ready_unclaimed alone")
	assert.Contains(t, got, "Thread history")
}
