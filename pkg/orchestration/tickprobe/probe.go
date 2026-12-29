// Package tickprobe collects evidence for slow supervisor ticks.
package tickprobe

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// Slow tick probe (JOB-212). One selfdev tick took 7.3s while every store
// call, even a 4ms reader-pool list, took about 90ms or a multiple of it.
// That pattern fits a stalled process (CPU starvation, cgroup throttling,
// GC) as well as a stalled database (WAL checkpoint, writer queue, a
// housekeeping step holding the writer), and the existing spans cannot say
// which. A tick at or over DefaultThreshold now logs one "slow tick" record
// with the evidence for each candidate and a list of hints; the same
// attributes go on the tick span. Quiet ticks cost two cheap snapshots.

// DefaultThreshold is the default tick length that gets a report. A quiet
// tick is under 0.1s (docs/verify/tick-latency.md).
const DefaultThreshold = time.Second

// stallEvery is how often the stall monitor expects to run, and
// stallFloor how late a run must be to count as a stall of the process.
const (
	stallEvery = 20 * time.Millisecond
	stallFloor = 40 * time.Millisecond
)

// probeKeep bounds the stalls and housekeeping runs kept for later ticks.
const probeKeep = 256

type stall struct {
	at   time.Time // when the late run happened
	late time.Duration
}

type hkRun struct {
	name       string
	start, end time.Time // end is zero while the step runs
}

// Snapshot is what a tick compares at its start and end.
type Snapshot struct {
	at       time.Time
	numGC    uint32
	gcPause  time.Duration
	psi      map[string]uint64 // "cpu", "io", "memory": some total, microseconds
	throttle cpuThrottle
	dbMod    time.Time
	dbSize   int64
	walSize  int64
	pool     map[string]sqlite.PoolWait
	reads    map[string]int64
}

// cpuThrottle is the cgroup cpu.stat throttling counters.
type cpuThrottle struct {
	throttled, usec uint64
}

// Probe collects the evidence. The zero value is not usable; build it
// with New.
type Probe struct {
	Threshold time.Duration
	proc      string // /proc, a test points it at a fixture
	// cgroupDir is the controller's cgroup directory, "" when unknown.
	cgroupDir string
	dbPath    string                            // "" for a store that is not a file
	pool      func() map[string]sqlite.PoolWait // nil for Postgres
	// reads counts reader-pool queries by tick step (#1523); nil for
	// Postgres.
	reads func() map[string]int64
	// writers lists the recent uses of the SQLite writer (#1273); nil for
	// Postgres.
	writers func() []sqlite.WriterCall

	mu     sync.Mutex
	stalls []stall
	hk     []hkRun
}

// New creates a probe with optional SQLite diagnostics.
func New(slow time.Duration, dbPath string, db *sqlite.Store) *Probe {
	if slow <= 0 {
		slow = DefaultThreshold
	}
	p := &Probe{Threshold: slow, proc: "/proc", dbPath: dbPath}
	if db != nil {
		p.pool, p.writers, p.reads = db.PoolWaits, db.WriterCalls, db.ReadCounts
	}
	p.cgroupDir = cgroupDirOf(p.proc)
	return p
}

// cgroupDirOf returns the cgroup v2 directory of this process.
func cgroupDirOf(proc string) string {
	b, err := os.ReadFile(filepath.Join(proc, "self", "cgroup"))
	if err != nil {
		return ""
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, "0::"); ok {
			return filepath.Join("/sys/fs/cgroup", rest)
		}
	}
	return ""
}

// Monitor records every time it ran late, until ctx ends. A late run means
// the process was not scheduled (CPU starvation, cgroup throttling, a GC
// stop-the-world, a stopped VM), whatever the store was doing.
func (p *Probe) Monitor(ctx context.Context) {
	t := time.NewTicker(stallEvery)
	defer t.Stop()
	prev := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if late := now.Sub(prev) - stallEvery; late >= stallFloor {
				p.addStall(now, late)
			}
			prev = now
		}
	}
}

func (p *Probe) addStall(at time.Time, late time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stalls = append(p.stalls, stall{at: at, late: late})
	if len(p.stalls) > probeKeep {
		p.stalls = slices.Clone(p.stalls[len(p.stalls)-probeKeep:])
	}
}

// HouseStart notes that housekeeping step name began and returns the call
// that notes its end.
func (p *Probe) HouseStart(name string, start time.Time) func(end time.Time) {
	p.mu.Lock()
	p.hk = append(p.hk, hkRun{name: name, start: start})
	i := len(p.hk) - 1
	p.mu.Unlock()
	return func(end time.Time) {
		p.mu.Lock()
		defer p.mu.Unlock()
		// The ring may have moved on; find the run again.
		for j := min(i, len(p.hk)-1); j >= 0; j-- {
			if p.hk[j].name == name && p.hk[j].start.Equal(start) {
				p.hk[j].end = end
				break
			}
		}
		if len(p.hk) > probeKeep {
			p.hk = slices.Clone(p.hk[len(p.hk)-probeKeep:])
		}
	}
}

// Snap captures process and store counters at a tick boundary.
func (p *Probe) Snap() Snapshot {
	s := Snapshot{at: time.Now()}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	s.numGC, s.gcPause = ms.NumGC, time.Duration(ms.PauseTotalNs)
	s.psi = map[string]uint64{}
	for _, k := range []string{"cpu", "io", "memory"} {
		if v, ok := readPSI(filepath.Join(p.proc, "pressure", k)); ok {
			s.psi[k] = v
		}
	}
	if p.cgroupDir != "" {
		s.throttle = readThrottle(filepath.Join(p.cgroupDir, "cpu.stat"))
	}
	if p.dbPath != "" {
		if fi, err := os.Stat(p.dbPath); err == nil {
			s.dbMod, s.dbSize = fi.ModTime(), fi.Size()
		}
		if fi, err := os.Stat(p.dbPath + "-wal"); err == nil {
			s.walSize = fi.Size()
		}
	}
	if p.pool != nil {
		s.pool = p.pool()
	}
	if p.reads != nil {
		s.reads = p.reads()
	}
	return s
}

// readPSI returns the "some" total of a pressure file, in microseconds.
func readPSI(path string) (uint64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		if !strings.HasPrefix(line, "some ") {
			continue
		}
		for f := range strings.FieldsSeq(line) {
			if v, ok := strings.CutPrefix(f, "total="); ok {
				n, err := strconv.ParseUint(v, 10, 64)
				return n, err == nil
			}
		}
	}
	return 0, false
}

func readThrottle(path string) cpuThrottle {
	var t cpuThrottle
	b, err := os.ReadFile(path)
	if err != nil {
		return t
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		k, v, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			continue
		}
		switch k {
		case "nr_throttled":
			t.throttled = n
		case "throttled_usec":
			t.usec = n
		}
	}
	return t
}

// Report is the evidence for one slow tick.
type Report struct {
	SlowestStep string
	StepSeconds float64
	// GCCycles and GCPause are the Go collector's work during the tick.
	GCCycles uint32
	GCPause  time.Duration
	// Stalls are the monitor's late runs inside the tick: the process was
	// not running. StallMax is the longest, StallTotal the sum.
	Stalls     int
	StallMax   time.Duration
	StallTotal time.Duration
	// PSI is the time some task of the host waited for the resource during
	// the tick, per resource.
	PSI map[string]time.Duration
	// Throttled is how long the controller's cgroup was CPU-throttled.
	Throttled        time.Duration
	ThrottledPeriods uint64
	// DBWritten is set when the database file was written during the tick:
	// a WAL checkpoint copies pages into it. WALBytes is the WAL size at
	// the end, WALDelta its change.
	DBWritten bool
	DBGrew    int64
	WALBytes  int64
	WALDelta  int64
	// Pool is the connection wait during the tick, per pool.
	Pool map[string]sqlite.PoolWait
	// StepReads is the reader-pool queries the tick made, per tick step
	// ("" for calls outside a step with no caller name). It names the
	// step behind pool_reader_waits (#1523).
	StepReads map[string]int64
	// CallerReads is the reads made outside any step by a named caller (an
	// RPC method, a pump; store.WithCaller), the callerReadsKept busiest
	// (#1529).
	CallerReads map[string]int64
	// Housekeeping names the steps that ran during the tick.
	Housekeeping []string
	// SlowestTrigger and TriggerSeconds name the trigger that took longest
	// in the run_triggers step; set only when that step is the slowest
	// (#1288).
	SlowestTrigger string
	TriggerSeconds float64
	// SlowCall is the store call that spent longest queued for and holding
	// the writer, among the slowest step's calls when it made any (#1273).
	// BlockedBy on it names what held the writer when it began to queue.
	SlowCall *sqlite.WriterCall
	// Holders are the operations that held the writer during the tick,
	// longest first, as "step/op=seconds".
	Holders []string
	// LongestHold is the single call that held the writer longest in the
	// tick. Holders add calls up by label, so a long total there can be
	// many short holds (#1338).
	LongestHold *sqlite.WriterCall
	// Checkpoints counts the writes in the tick whose COMMIT ran a WAL
	// checkpoint, CheckpointSeconds the time those commits took (#1489).
	Checkpoints       int
	CheckpointSeconds float64
	// StepWaits lists, per tick step, the calls that queued for the writer
	// (#1468), steps with the most total wait first.
	StepWaits []StepWait
	// HostLoad is /proc/loadavg and HostIOPressure /proc/pressure/io
	// (host-wide, not the cgroup's) when the report was made; "" when
	// unreadable (#1542). A stall of the file system shows here when the
	// controller's own PSI stays quiet.
	HostLoad, HostIOPressure string
	Hints                    []string
}

// StepWait is the writer waits of one tick step. Step is "" for calls made
// outside a tick step (hook workers, script steps); it is logged as
// "(none)".
type StepWait struct {
	Step string `json:"step"`
	// Calls is how many calls of the step waited, Seconds their total
	// wait. Waits is capped at stepWaitsKept, longest wait first.
	Calls   int        `json:"calls"`
	Seconds float64    `json:"wait_seconds"`
	Waits   []CallWait `json:"waits"`
}

// CallWait is one call that waited on the writer. BlockedBy is the holder
// when the call began to queue; BlockedByHold is how long that holder kept
// the writer, 0 when it is not among the kept calls.
type CallWait struct {
	Call          string  `json:"call"`
	WaitSeconds   float64 `json:"wait_seconds"`
	BlockedBy     string  `json:"blocked_by"`
	BlockedByHold float64 `json:"blocked_by_hold_seconds"`
}

// Bounds on the step_waits record: calls per step, steps per tick.
const (
	stepWaitsKept = 5
	stepsKept     = 8
	// stepWaitFloor is the shortest wait listed, the writer log's own
	// floor: shorter waits are queueing noise.
	stepWaitFloor = 10 * time.Millisecond
)

// callerReadsKept bounds the callers listed in a slow-tick record.
const callerReadsKept = 5

// topN keeps the n largest counts of m, ties by name; m itself when it
// already fits.
func topN(m map[string]int64, n int) map[string]int64 {
	if len(m) <= n {
		return m
	}
	keys := slices.SortedFunc(maps.Keys(m), func(a, b string) int {
		return cmp.Or(cmp.Compare(m[b], m[a]), cmp.Compare(a, b))
	})
	out := make(map[string]int64, n)
	for _, k := range keys[:n] {
		out[k] = m[k]
	}
	return out
}

// Report diffs the two snapshots. steps is the tick's seconds per step.
func (p *Probe) Report(a, b Snapshot, steps map[string]float64) Report {
	d := b.at.Sub(a.at)
	r := Report{
		GCCycles: b.numGC - a.numGC, GCPause: b.gcPause - a.gcPause,
		PSI:       map[string]time.Duration{},
		Throttled: time.Duration(b.throttle.usec-a.throttle.usec) * time.Microsecond, ThrottledPeriods: b.throttle.throttled - a.throttle.throttled,
		WALBytes: b.walSize, WALDelta: b.walSize - a.walSize,
		DBWritten: !b.dbMod.IsZero() && b.dbMod.After(a.dbMod),
		DBGrew:    b.dbSize - a.dbSize,
	}
	for _, name := range slices.Sorted(maps.Keys(steps)) {
		if steps[name] > r.StepSeconds {
			r.SlowestStep, r.StepSeconds = name, steps[name]
		}
	}
	for k, v := range b.psi {
		if w, ok := a.psi[k]; ok && v >= w {
			r.PSI[k] = time.Duration(v-w) * time.Microsecond
		}
	}
	if len(b.pool) > 0 {
		r.Pool = map[string]sqlite.PoolWait{}
		for k, v := range b.pool {
			w := a.pool[k]
			r.Pool[k] = sqlite.PoolWait{Count: v.Count - w.Count, Duration: v.Duration - w.Duration}
		}
	}
	for k, v := range b.reads {
		if n := v - a.reads[k]; n > 0 {
			if name, ok := strings.CutPrefix(k, store.CallerPrefix); ok {
				if r.CallerReads == nil {
					r.CallerReads = map[string]int64{}
				}
				r.CallerReads[name] = n
				continue
			}
			if r.StepReads == nil {
				r.StepReads = map[string]int64{}
			}
			r.StepReads[k] = n
		}
	}
	r.CallerReads = topN(r.CallerReads, callerReadsKept)
	p.mu.Lock()
	for _, s := range p.stalls {
		if !s.at.Before(a.at) && !s.at.After(b.at) {
			r.Stalls++
			r.StallTotal += s.late
			r.StallMax = max(r.StallMax, s.late)
		}
	}
	for _, h := range p.hk {
		// Ran at some point inside [a.at, b.at]; a step still running has no end.
		if h.start.After(b.at) || (!h.end.IsZero() && h.end.Before(a.at)) {
			continue
		}
		r.Housekeeping = append(r.Housekeeping, h.name)
	}
	p.mu.Unlock()
	r.SlowCall, r.LongestHold, r.Holders = p.writerEvidence(a.at, b.at, r.SlowestStep)
	r.Checkpoints, r.CheckpointSeconds = p.checkpoints(a.at, b.at)
	r.StepWaits = p.stepWaits(a.at, b.at)
	r.HostLoad, r.HostIOPressure = p.hostLoad()
	r.Hints = hints(r, d)
	return r
}

// hostLoad reads the host's load average and io pressure lines.
func (p *Probe) hostLoad() (load, ioPressure string) {
	if b, err := os.ReadFile(filepath.Join(p.proc, "loadavg")); err == nil {
		load = strings.TrimSpace(string(b))
	}
	if b, err := os.ReadFile(filepath.Join(p.proc, "pressure", "io")); err == nil {
		ioPressure = strings.Join(strings.Split(strings.TrimSpace(string(b)), "\n"), "; ")
	}
	return load, ioPressure
}

// holdersKept is how many holders a report names.
const holdersKept = 5

// checkpoints counts the writer calls overlapping [from, to] whose COMMIT
// ran a WAL checkpoint, and the commit time they spent.
func (p *Probe) checkpoints(from, to time.Time) (n int, seconds float64) {
	if p.writers == nil {
		return 0, 0
	}
	for _, c := range p.writers() {
		if c.Checkpoint && !c.End().Before(from) && !c.Start.After(to) {
			n++
			seconds += c.Commit.Seconds()
		}
	}
	return n, seconds
}

// writerEvidence picks the slowest writer call and the longest holders
// among the calls that overlap [from, to].
func (p *Probe) writerEvidence(from, to time.Time, step string) (slowest, longest *sqlite.WriterCall, holders []string) {
	if p.writers == nil {
		return nil, nil, nil
	}
	calls := p.writers()
	var overall *sqlite.WriterCall
	held := map[string]time.Duration{}
	for i := range calls {
		c := &calls[i]
		if c.End().Before(from) || c.Start.After(to) {
			continue
		}
		if overall == nil || c.Wait+c.Hold > overall.Wait+overall.Hold {
			overall = c
		}
		if c.Step == step && (slowest == nil || c.Wait+c.Hold > slowest.Wait+slowest.Hold) {
			slowest = c
		}
		if longest == nil || c.Hold > longest.Hold {
			longest = c
		}
		// Only the time inside the tick counts.
		s, e := c.Start.Add(c.Wait), c.End()
		if s.Before(from) {
			s = from
		}
		if e.After(to) {
			e = to
		}
		if e.After(s) {
			held[c.Label()] += e.Sub(s)
		}
	}
	if overall == nil {
		return nil, nil, nil
	}
	if step == "" || slowest == nil {
		slowest = overall
	}
	names := slices.SortedFunc(maps.Keys(held), func(x, y string) int {
		if c := cmp.Compare(held[y], held[x]); c != 0 {
			return c
		}
		return cmp.Compare(x, y)
	})
	names = names[:min(len(names), holdersKept)]
	holders = make([]string, len(names))
	for i, n := range names {
		holders[i] = fmt.Sprintf("%s=%.3f", n, held[n].Seconds())
	}
	return slowest, longest, holders
}

// stepWaits groups the writer waits that overlap [from, to] by tick step.
func (p *Probe) stepWaits(from, to time.Time) []StepWait {
	if p.writers == nil {
		return nil
	}
	calls := p.writers()
	byStep := map[string]*StepWait{}
	waits := map[string][]CallWait{}
	for i := range calls {
		c := &calls[i]
		got := c.Start.Add(c.Wait)
		if c.Wait < stepWaitFloor || got.Before(from) || c.Start.After(to) {
			continue
		}
		sw := byStep[c.Step]
		if sw == nil {
			sw = &StepWait{Step: c.Step}
			byStep[c.Step] = sw
		}
		sw.Calls++
		sw.Seconds += c.Wait.Seconds()
		waits[c.Step] = append(waits[c.Step], CallWait{
			Call: c.Label(), WaitSeconds: c.Wait.Seconds(),
			BlockedBy: c.BlockedBy, BlockedByHold: blockerHold(calls, c).Seconds(),
		})
	}
	out := make([]StepWait, 0, len(byStep))
	for step, sw := range byStep {
		w := waits[step]
		slices.SortStableFunc(w, func(x, y CallWait) int { return cmp.Compare(y.WaitSeconds, x.WaitSeconds) })
		sw.Waits = w[:min(len(w), stepWaitsKept)]
		out = append(out, *sw)
	}
	slices.SortFunc(out, func(x, y StepWait) int {
		if c := cmp.Compare(y.Seconds, x.Seconds); c != 0 {
			return c
		}
		return cmp.Compare(x.Step, y.Step)
	})
	return out[:min(len(out), stepsKept)]
}

// blockerHold is how long the call named by c.BlockedBy kept the writer:
// the one holding it when c began to queue, else the last to release
// before that. Zero when it is not among calls.
func blockerHold(calls []sqlite.WriterCall, c *sqlite.WriterCall) time.Duration {
	var best *sqlite.WriterCall
	covers := false
	for i := range calls {
		o := &calls[i]
		if o == c || o.Label() != c.BlockedBy {
			continue
		}
		cov := !o.Start.Add(o.Wait).After(c.Start) && !o.End().Before(c.Start)
		switch {
		case cov && (!covers || o.Hold > best.Hold):
			best, covers = o, true
		case !cov && !covers && !o.End().After(c.Start) && (best == nil || o.End().After(best.End())):
			best = o
		}
	}
	if best == nil {
		return 0
	}
	return best.Hold
}

// hints names each candidate cause the evidence supports, so a reader
// starts from them. None is proof: the numbers are in the record.
func hints(r Report, d time.Duration) []string {
	var h []string
	frac := func(x time.Duration, f float64) bool { return x > 0 && float64(x) >= f*float64(d) }
	if r.StallMax >= stallFloor {
		h = append(h, "process_stalled")
	}
	if frac(r.PSI["cpu"], 0.1) {
		h = append(h, "cpu_pressure")
	}
	if frac(r.Throttled, 0.05) {
		h = append(h, "cgroup_throttled")
	}
	if frac(r.PSI["io"], 0.1) {
		h = append(h, "io_pressure")
	}
	if frac(r.PSI["memory"], 0.05) {
		h = append(h, "memory_pressure")
	}
	if r.GCPause >= 50*time.Millisecond {
		h = append(h, "gc")
	}
	if r.DBWritten {
		h = append(h, "db_file_written")
	}
	if r.Checkpoints > 0 {
		h = append(h, "wal_checkpoint")
	}
	if c := r.LongestHold; c != nil && c.BGCheckpoint {
		h = append(h, "bg_checkpoint")
	}
	if c := r.LongestHold; c != nil && c.WALRestart {
		h = append(h, "wal_restart")
	}
	if c := r.LongestHold; c != nil && c.CommitSync >= 100*time.Millisecond {
		h = append(h, "wal_sync_slow")
	}
	if w, ok := r.Pool["writer"]; ok && frac(w.Duration, 0.2) {
		h = append(h, "writer_queue")
	}
	for _, n := range slices.Compact(slices.Sorted(slices.Values(r.Housekeeping))) {
		h = append(h, "housekeeping:"+n)
	}
	if len(h) == 0 {
		h = append(h, "none")
	}
	return h
}

// Attrs flattens the report into log and span attributes.
func (r Report) Attrs() []attribute.KeyValue {
	a := []attribute.KeyValue{
		attribute.String("jobshop.tick.slowest_step", r.SlowestStep),
		attribute.Float64("jobshop.tick.slowest_step_seconds", r.StepSeconds),
		attribute.Int64("jobshop.tick.gc_cycles", int64(r.GCCycles)),
		attribute.Float64("jobshop.tick.gc_pause_seconds", r.GCPause.Seconds()),
		attribute.Int("jobshop.tick.stalls", r.Stalls),
		attribute.Float64("jobshop.tick.stall_max_seconds", r.StallMax.Seconds()),
		attribute.Float64("jobshop.tick.stall_total_seconds", r.StallTotal.Seconds()),
		attribute.Float64("jobshop.tick.throttled_seconds", r.Throttled.Seconds()),
		attribute.Bool("jobshop.tick.db_written", r.DBWritten),
		attribute.Int64("jobshop.tick.wal_bytes", r.WALBytes),
		attribute.Int64("jobshop.tick.wal_delta_bytes", r.WALDelta),
		attribute.StringSlice("jobshop.tick.hints", r.Hints),
	}
	if c := r.SlowCall; c != nil {
		a = append(a,
			attribute.String("jobshop.tick.slowest_call", c.Label()),
			attribute.Float64("jobshop.tick.slowest_call_wait_seconds", c.Wait.Seconds()),
			attribute.Float64("jobshop.tick.slowest_call_hold_seconds", c.Hold.Seconds()),
			attribute.String("jobshop.tick.slowest_call_blocked_by", c.BlockedBy),
			attribute.String("jobshop.tick.slowest_call_key", c.Key))
	}
	if c := r.LongestHold; c != nil {
		a = append(a,
			attribute.String("jobshop.tick.longest_hold_call", c.Label()),
			attribute.String("jobshop.tick.longest_hold_key", c.Key),
			attribute.Float64("jobshop.tick.longest_hold_seconds", c.Hold.Seconds()),
			attribute.Float64("jobshop.tick.longest_hold_commit_seconds", c.Commit.Seconds()),
			attribute.Int64("jobshop.tick.longest_hold_commit_bytes", c.CommitBytes),
			attribute.Float64("jobshop.tick.longest_hold_commit_sync_seconds", c.CommitSync.Seconds()),
			attribute.Bool("jobshop.tick.longest_hold_checkpoint", c.Checkpoint),
			attribute.Bool("jobshop.tick.longest_hold_bg_checkpoint", c.BGCheckpoint),
			attribute.Bool("jobshop.tick.longest_hold_wal_restart", c.WALRestart),
			attribute.Bool("jobshop.tick.longest_hold_wal_truncated", c.WALTruncated),
			attribute.Int64("jobshop.tick.longest_hold_wal_before_bytes", c.WALBefore),
			attribute.Int64("jobshop.tick.longest_hold_wal_after_bytes", c.WALAfter),
			attribute.Bool("jobshop.tick.longest_hold_active", c.Active))
	}
	if c := r.LongestHold; c != nil && len(c.CommitWhere) > 0 {
		a = append(a, attribute.StringSlice("jobshop.tick.longest_hold_commit_where", c.CommitWhere))
	}
	if c := r.LongestHold; c != nil && c.Sampled {
		// Only a commit that outlasted the first sample has these (#1542).
		a = append(a,
			attribute.Int64("jobshop.tick.longest_hold_commit_write_bytes", c.CommitWriteBytes),
			attribute.Int64("jobshop.tick.longest_hold_commit_wchar", c.CommitWchar),
			attribute.String("jobshop.tick.longest_hold_host_loadavg", c.HostLoad),
			attribute.String("jobshop.tick.longest_hold_host_psi_io", c.HostIOPressure))
		if len(c.CommitBlocked) > 0 {
			a = append(a, attribute.StringSlice("jobshop.tick.longest_hold_commit_blocked", c.CommitBlocked))
		}
	}
	if r.HostLoad != "" {
		a = append(a, attribute.String("jobshop.tick.host_loadavg", r.HostLoad))
	}
	if r.HostIOPressure != "" {
		a = append(a, attribute.String("jobshop.tick.host_psi_io", r.HostIOPressure))
	}
	if r.Checkpoints > 0 {
		a = append(a,
			attribute.Int("jobshop.tick.checkpoints", r.Checkpoints),
			attribute.Float64("jobshop.tick.checkpoint_commit_seconds", r.CheckpointSeconds))
	}
	if len(r.Holders) > 0 {
		a = append(a, attribute.StringSlice("jobshop.tick.writer_holders", r.Holders))
	}
	if len(r.StepWaits) > 0 {
		sw := slices.Clone(r.StepWaits)
		for i := range sw {
			if sw[i].Step == "" {
				sw[i].Step = "(none)"
			}
		}
		// A fixed shape of strings and numbers always marshals.
		b, _ := json.Marshal(sw)
		a = append(a, attribute.String("jobshop.tick.step_waits", string(b)))
	}
	if len(r.StepReads) > 0 {
		reads := make(map[string]int64, len(r.StepReads))
		for k, n := range r.StepReads {
			reads[cmp.Or(k, "(none)")] = n
		}
		// A map of strings to numbers always marshals, keys sorted.
		b, _ := json.Marshal(reads)
		a = append(a, attribute.String("jobshop.tick.step_reads", string(b)))
	}
	if len(r.CallerReads) > 0 {
		// A map of strings to numbers always marshals, keys sorted.
		b, _ := json.Marshal(r.CallerReads)
		a = append(a, attribute.String("jobshop.tick.caller_reads", string(b)))
	}
	if r.SlowestTrigger != "" {
		a = append(a,
			attribute.String("jobshop.tick.slowest_trigger", r.SlowestTrigger),
			attribute.Float64("jobshop.tick.slowest_trigger_seconds", r.TriggerSeconds))
	}
	for _, k := range slices.Sorted(maps.Keys(r.PSI)) {
		a = append(a, attribute.Float64("jobshop.tick.psi_"+k+"_seconds", r.PSI[k].Seconds()))
	}
	for _, k := range slices.Sorted(maps.Keys(r.Pool)) {
		a = append(a,
			attribute.Int64("jobshop.tick.pool_"+k+"_waits", r.Pool[k].Count),
			attribute.Float64("jobshop.tick.pool_"+k+"_wait_seconds", r.Pool[k].Duration.Seconds()))
	}
	return a
}
