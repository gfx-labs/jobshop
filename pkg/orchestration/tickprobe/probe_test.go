package tickprobe

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// writeFile writes name under dir, replacing it.
func writeFile(t *testing.T, dir, name, body string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o755))
	testutil.WriteText(t, filepath.Join(dir, name), body)
}

func psi(total int) string {
	return "some avg10=0.00 avg60=0.00 avg300=0.00 total=" + strconv.Itoa(total) + "\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
}

// TestTickProbeReport (JOB-212): the evidence for a slow tick comes from
// the difference of two snapshots, and each candidate cause sets its hint.
func TestTickProbeReport(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	p.cgroupDir = filepath.Join(dir, "cg")
	writeFile(t, dir, "db", "x")
	writeFile(t, dir, "db-wal", "xx")
	writeFile(t, dir, "proc/pressure/cpu", psi(1_000_000))
	writeFile(t, dir, "proc/pressure/io", psi(0))
	writeFile(t, dir, "cg/cpu.stat", "nr_periods 10\nnr_throttled 1\nthrottled_usec 5000\n")
	p.pool = func() map[string]sqlite.PoolWait {
		return map[string]sqlite.PoolWait{"writer": {Count: 1, Duration: time.Second}}
	}

	a := p.Snap()
	// Quiet: nothing moved, so no hint.
	quiet := p.Report(a, a, map[string]float64{"sweep": 0.01})
	assert.Equal(t, []string{"none"}, quiet.Hints)
	assert.Equal(t, "sweep", quiet.SlowestStep)

	// Evidence of a stalled process and a busy writer inside the tick.
	writeFile(t, dir, "proc/pressure/cpu", psi(1_000_000+3_000_000))
	writeFile(t, dir, "cg/cpu.stat", "nr_periods 40\nnr_throttled 20\nthrottled_usec 2005000\n")
	writeFile(t, dir, "db-wal", "xxxxxx")
	p.pool = func() map[string]sqlite.PoolWait {
		return map[string]sqlite.PoolWait{"writer": {Count: 4, Duration: 3 * time.Second}}
	}
	b := p.Snap()
	b.at = a.at.Add(7 * time.Second)
	b.dbMod = a.dbMod.Add(time.Second)
	p.addStall(a.at.Add(time.Second), 90*time.Millisecond)
	p.addStall(a.at.Add(-time.Hour), 900*time.Millisecond) // before the tick: not counted
	end := p.HouseStart("maintain_store", a.at.Add(time.Second))
	end(a.at.Add(3 * time.Second))
	p.HouseStart("compress_journals", a.at.Add(-time.Hour))(a.at.Add(-time.Hour + time.Second)) // earlier

	r := p.Report(a, b, map[string]float64{"sweep": 0.01, "supervise": 7.1})
	assert.Equal(t, "supervise", r.SlowestStep)
	assert.Equal(t, 1, r.Stalls)
	assert.Equal(t, 90*time.Millisecond, r.StallMax)
	assert.Equal(t, 3*time.Second, r.PSI["cpu"])
	assert.Equal(t, 2*time.Second, r.Throttled)
	assert.Equal(t, uint64(19), r.ThrottledPeriods)
	assert.Equal(t, int64(4), r.WALDelta)
	assert.True(t, r.DBWritten)
	assert.Equal(t, int64(3), r.Pool["writer"].Count)
	assert.Equal(t, 2*time.Second, r.Pool["writer"].Duration)
	assert.Equal(t, []string{"maintain_store"}, r.Housekeeping)
	assert.ElementsMatch(t, []string{
		"process_stalled", "cpu_pressure", "cgroup_throttled", "db_file_written", "writer_queue", "housekeeping:maintain_store",
	}, r.Hints)
}

// TestTickProbeWriter (#1273): a slow tick names the slowest store call of
// its slowest step and what held the writer, and the longest holders.
func TestTickProbeWriter(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(26 * time.Second)
	at := func(d time.Duration) time.Time { return a.at.Add(d) }
	p.writers = func() []sqlite.WriterCall {
		return []sqlite.WriterCall{
			{Step: "supervise", Op: "Update", Start: at(-time.Hour), Wait: time.Second, Hold: time.Second}, // before the tick
			{Step: "supervise", Op: "Claim", Start: at(0), Hold: 20 * time.Second},
			{Step: "sweep", Op: "Expire", Start: at(time.Second), Wait: 19 * time.Second, Hold: 5 * time.Millisecond, BlockedBy: "supervise/Claim"},
			{Step: "sweep_runs", Op: "Update", Start: at(22 * time.Second), Wait: time.Second, Hold: time.Second},
		}
	}
	r := p.Report(a, b, map[string]float64{"sweep": 24.9, "supervise": 20.1, "sweep_runs": 2})
	require.Equal(t, "sweep", r.SlowestStep)
	require.NotNil(t, r.SlowCall)
	assert.Equal(t, "sweep/Expire", r.SlowCall.Label())
	assert.Equal(t, "supervise/Claim", r.SlowCall.BlockedBy)
	assert.Equal(t, []string{"supervise/Claim=20.000", "sweep_runs/Update=1.000", "sweep/Expire=0.005"}, r.Holders)

	var out strings.Builder
	for _, kv := range r.Attrs() {
		out.WriteString(string(kv.Key) + "=" + kv.Value.String() + "\n")
	}
	assert.Contains(t, out.String(), "jobshop.tick.slowest_call=sweep/Expire")
	assert.Contains(t, out.String(), "jobshop.tick.slowest_call_wait_seconds=19")
	assert.Contains(t, out.String(), "jobshop.tick.slowest_call_blocked_by=supervise/Claim")
	assert.Contains(t, out.String(), "jobshop.tick.writer_holders=")
	assert.Contains(t, out.String(), "jobshop.tick.longest_hold_call=supervise/Claim")
	assert.Contains(t, out.String(), "jobshop.tick.longest_hold_seconds=20")

	// A slowest step that made no writer call falls back to the slowest call.
	r = p.Report(a, b, map[string]float64{"probe_outages": 30})
	require.NotNil(t, r.SlowCall)
	assert.Equal(t, "supervise/Claim", r.SlowCall.Label())
}

// TestTickProbeWriterCollection (#1338): holders of a collection write are
// told apart by collection, and the longest single hold is named with its
// key, so many short Puts adding up to the tick are not read as one hold.
func TestTickProbeWriterCollection(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(10 * time.Second)
	var calls []sqlite.WriterCall
	for i := range 8 {
		calls = append(calls, sqlite.WriterCall{Op: "(*collection).Put", Collection: "inbox", Key: "m", Start: a.at.Add(time.Duration(i) * time.Second), Hold: time.Second})
	}
	calls = append(calls, sqlite.WriterCall{Op: "(*collection).Put", Collection: "journals", Key: "js-s-1", Start: a.at.Add(8 * time.Second), Hold: 1500 * time.Millisecond})
	p.writers = func() []sqlite.WriterCall { return calls }
	r := p.Report(a, b, map[string]float64{"run_triggers": 9})
	assert.Equal(t, []string{"(*collection).Put[inbox]=8.000", "(*collection).Put[journals]=1.500"}, r.Holders)
	require.NotNil(t, r.LongestHold)
	assert.Equal(t, "(*collection).Put[journals]", r.LongestHold.Label())
	assert.Equal(t, "js-s-1", r.LongestHold.Key)
}

// TestTickProbeStepWaits (#1468): every tick step that queued on the writer
// is listed with its calls, their waits and the holder with its hold, and
// the list is bounded per step and per tick.
func TestTickProbeStepWaits(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(10 * time.Second)
	at := func(d time.Duration) time.Time { return a.at.Add(d) }
	calls := []sqlite.WriterCall{
		{Op: "Put", Collection: "hook_invocations", Start: at(0), Hold: 3 * time.Second},
		{Step: "sweep_runs", Op: "Update", Start: at(time.Second), Wait: 2500 * time.Millisecond, Hold: time.Millisecond, BlockedBy: "Put[hook_invocations]"},
		{Step: "supervise", Op: "Claim", Start: at(4 * time.Second), Wait: 500 * time.Millisecond, Hold: time.Second, BlockedBy: "sweep_runs/Update"},
		{Step: "supervise", Op: "Update", Start: at(5 * time.Second), Wait: 1500 * time.Millisecond, Hold: time.Millisecond, BlockedBy: "supervise/Claim"},
		{Step: "supervise", Op: "Quick", Start: at(5 * time.Second), Wait: time.Millisecond, Hold: time.Millisecond}, // under the floor
		{Step: "sweep", Op: "Expire", Start: at(-time.Hour), Wait: time.Second, Hold: time.Second},                   // before the tick
	}
	for i := range 8 { // more steps than kept, each with little wait
		calls = append(calls, sqlite.WriterCall{Step: fmt.Sprintf("minor%d", i), Op: "Put", Start: at(8 * time.Second), Wait: 20 * time.Millisecond, Hold: time.Millisecond})
	}
	p.writers = func() []sqlite.WriterCall { return calls }
	r := p.Report(a, b, map[string]float64{"sweep_runs": 3})

	require.Len(t, r.StepWaits, stepsKept)
	sr := r.StepWaits[0]
	assert.Equal(t, "sweep_runs", sr.Step)
	require.Len(t, sr.Waits, 1)
	assert.Equal(t, CallWait{Call: "sweep_runs/Update", WaitSeconds: 2.5, BlockedBy: "Put[hook_invocations]", BlockedByHold: 3}, sr.Waits[0])
	sv := r.StepWaits[1]
	assert.Equal(t, "supervise", sv.Step)
	assert.Equal(t, 2, sv.Calls)
	assert.InDelta(t, 2.0, sv.Seconds, 1e-9)
	require.Len(t, sv.Waits, 2)
	assert.Equal(t, "supervise/Update", sv.Waits[0].Call)
	assert.Equal(t, "supervise/Claim", sv.Waits[0].BlockedBy)
	assert.Equal(t, 1.0, sv.Waits[0].BlockedByHold)
	assert.Equal(t, "supervise/Claim", sv.Waits[1].Call)
	assert.Equal(t, "sweep_runs/Update", sv.Waits[1].BlockedBy)

	var got string
	for _, kv := range r.Attrs() {
		if kv.Key == "jobshop.tick.step_waits" {
			got = kv.Value.AsString()
		}
	}
	assert.Contains(t, got, `"step":"sweep_runs"`)
	assert.Contains(t, got, `"call":"sweep_runs/Update","wait_seconds":2.5,"blocked_by":"Put[hook_invocations]","blocked_by_hold_seconds":3`)
	assert.Contains(t, got, `"step":"supervise"`)
	assert.NotContains(t, got, "Quick")
	assert.NotContains(t, got, "Expire")

	// Calls per step are capped, longest wait first.
	calls = nil
	for i := range 7 {
		calls = append(calls, sqlite.WriterCall{Step: "supervise", Op: fmt.Sprintf("Op%d", i), Start: at(time.Second), Wait: time.Duration(i+1) * 100 * time.Millisecond, Hold: time.Millisecond})
	}
	r = p.Report(a, b, map[string]float64{"supervise": 1})
	require.Len(t, r.StepWaits, 1)
	assert.Equal(t, 7, r.StepWaits[0].Calls)
	require.Len(t, r.StepWaits[0].Waits, stepWaitsKept)
	assert.Equal(t, "supervise/Op6", r.StepWaits[0].Waits[0].Call)
}

// TestTickProbeCheckpoint (#1489): a write whose COMMIT ran a WAL
// checkpoint in the tick sets the wal_checkpoint hint and is counted.
func TestTickProbeCheckpoint(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(2 * time.Second)
	p.writers = func() []sqlite.WriterCall {
		return []sqlite.WriterCall{
			{Step: "supervise", Op: "Put", Collection: "hook_calls", Start: a.at, Hold: 1250 * time.Millisecond, Commit: 1200 * time.Millisecond, Checkpoint: true},
			{Step: "supervise", Op: "Put", Collection: "hook_calls", Start: a.at, Hold: 20 * time.Millisecond, Commit: 15 * time.Millisecond},
		}
	}
	r := p.Report(a, b, map[string]float64{"supervise": 2})
	assert.Equal(t, 1, r.Checkpoints)
	assert.InDelta(t, 1.2, r.CheckpointSeconds, 1e-9)
	assert.Contains(t, r.Hints, "wal_checkpoint")
	assert.Equal(t, 1250*time.Millisecond, r.LongestHold.Hold)
}

// TestTickProbeBackgroundCheckpoint (#1520): a long commit that overlapped
// the background checkpoint gets the bg_checkpoint hint and attribute, and
// is not counted as a checkpoint inside COMMIT.
func TestTickProbeBackgroundCheckpoint(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(2 * time.Second)
	p.writers = func() []sqlite.WriterCall {
		return []sqlite.WriterCall{
			{Step: "run_triggers", Op: "Put", Collection: "hook_invocations", Start: a.at, Hold: 1500 * time.Millisecond, Commit: 1400 * time.Millisecond, BGCheckpoint: true},
		}
	}
	r := p.Report(a, b, map[string]float64{"run_triggers": 2})
	assert.Zero(t, r.Checkpoints)
	assert.Contains(t, r.Hints, "bg_checkpoint")
	assert.NotContains(t, r.Hints, "wal_checkpoint")
	assert.Contains(t, r.Attrs(), attribute.Bool("jobshop.tick.longest_hold_bg_checkpoint", true))
}

// TestTickProbeStepReads (#1523): a slow tick lists the reader-pool queries
// each step made, so pool_reader_waits can be traced to a step.
func TestTickProbeStepReads(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	p.reads = func() map[string]int64 { return map[string]int64{"supervise": 10, "sweep": 2} }
	a := p.Snap()
	p.reads = func() map[string]int64 { return map[string]int64{"supervise": 40, "sweep": 2, "": 7} }
	b := p.Snap()
	b.at = a.at.Add(2 * time.Second)
	r := p.Report(a, b, map[string]float64{"supervise": 2})
	assert.Equal(t, map[string]int64{"supervise": 30, "": 7}, r.StepReads, "unchanged steps are left out")
	assert.Contains(t, r.Attrs(), attribute.String("jobshop.tick.step_reads", `{"(none)":7,"supervise":30}`))
}

// TestTickProbeWALRestart (#1526): a long commit that restarted and trimmed
// the WAL gets the wal_restart hint and the attributes naming it.
func TestTickProbeWALRestart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(2 * time.Second)
	p.writers = func() []sqlite.WriterCall {
		return []sqlite.WriterCall{
			{
				Step: "supervise", Op: "Update", Collection: "hook_attempts", Start: a.at,
				Hold: time.Second, Commit: 970 * time.Millisecond,
				WALBefore: 4 << 20, WALAfter: 2 << 20, WALRestart: true, WALTruncated: true,
			},
		}
	}
	r := p.Report(a, b, map[string]float64{"supervise": 2})
	assert.Contains(t, r.Hints, "wal_restart")
	attrs := r.Attrs()
	assert.Contains(t, attrs, attribute.Bool("jobshop.tick.longest_hold_wal_restart", true))
	assert.Contains(t, attrs, attribute.Bool("jobshop.tick.longest_hold_wal_truncated", true))
	assert.Contains(t, attrs, attribute.Int64("jobshop.tick.longest_hold_wal_before_bytes", 4<<20))
	assert.Contains(t, attrs, attribute.Int64("jobshop.tick.longest_hold_wal_after_bytes", 2<<20))
}

// TestTickProbeCommitSync (#1532): the slow-tick record carries the bytes
// the longest commit wrote and the WAL fsync probe taken after it.
func TestTickProbeCommitSync(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(2 * time.Second)
	p.writers = func() []sqlite.WriterCall {
		return []sqlite.WriterCall{{
			Step: "supervise", Op: "Put", Collection: "hook_invocations", Start: a.at,
			Hold: 1200 * time.Millisecond, Commit: 1100 * time.Millisecond,
			CommitBytes: 24 << 10, CommitSync: 800 * time.Millisecond,
		}}
	}
	r := p.Report(a, b, map[string]float64{"supervise": 2})
	assert.Contains(t, r.Hints, "wal_sync_slow")
	attrs := r.Attrs()
	assert.Contains(t, attrs, attribute.Int64("jobshop.tick.longest_hold_commit_bytes", 24<<10))
	assert.Contains(t, attrs, attribute.Float64("jobshop.tick.longest_hold_commit_sync_seconds", 0.8))
}

// TestTickProbeCallerReads (#1529): reads outside a step are listed per
// caller, the busiest five, apart from the step reads.
func TestTickProbeCallerReads(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	p.reads = func() map[string]int64 { return map[string]int64{} }
	a := p.Snap()
	p.reads = func() map[string]int64 {
		m := map[string]int64{"supervise": 3, "": 1}
		for i, n := range []string{"a", "b", "c", "d", "e", "f", "g"} {
			m[store.CallerPrefix+"rpc "+n] = int64(10 + i)
		}
		return m
	}
	b := p.Snap()
	b.at = a.at.Add(2 * time.Second)
	r := p.Report(a, b, map[string]float64{"supervise": 2})
	assert.Equal(t, map[string]int64{"supervise": 3, "": 1}, r.StepReads)
	assert.Equal(t, map[string]int64{"rpc g": 16, "rpc f": 15, "rpc e": 14, "rpc d": 13, "rpc c": 12}, r.CallerReads)
	assert.Contains(t, r.Attrs(), attribute.String("jobshop.tick.caller_reads", `{"rpc c":12,"rpc d":13,"rpc e":14,"rpc f":15,"rpc g":16}`))
}

// TestTickProbeCommitWhere (#1535): the slow-tick record carries the COMMIT
// stack samples of the longest hold, and none for a commit with no samples.
func TestTickProbeCommitWhere(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	a := p.Snap()
	b := a
	b.at = a.at.Add(2 * time.Second)
	where := []string{"lib.write < sqlite.(*tx).Commit", "lib.sleep < sqlite.(*tx).Commit"}
	call := sqlite.WriterCall{Step: "supervise", Op: "Put", Start: a.at, Hold: 1200 * time.Millisecond, Commit: time.Second}
	p.writers = func() []sqlite.WriterCall { return []sqlite.WriterCall{call} }
	r := p.Report(a, b, map[string]float64{"supervise": 2})
	for _, kv := range r.Attrs() {
		assert.NotEqual(t, "jobshop.tick.longest_hold_commit_where", string(kv.Key))
	}

	call.CommitWhere = where
	r = p.Report(a, b, map[string]float64{"supervise": 2})
	assert.Contains(t, r.Attrs(), attribute.StringSlice("jobshop.tick.longest_hold_commit_where", where))
}

// TestTickProbeHostAndCommitEvidence (#1542): a report carries the host's
// load and io pressure and, for a sampled longest hold, the commit's write
// growth and blocked threads; an unreadable /proc or an unsampled commit
// adds none of them.
func TestTickProbeHostAndCommitEvidence(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	p := New(time.Second, filepath.Join(dir, "db"), nil)
	p.proc = filepath.Join(dir, "proc")
	attrs := func(r Report) map[string]string {
		m := map[string]string{}
		for _, kv := range r.Attrs() {
			m[string(kv.Key)] = kv.Value.String()
		}
		return m
	}
	hold := func(c sqlite.WriterCall) func() []sqlite.WriterCall {
		return func() []sqlite.WriterCall { return []sqlite.WriterCall{c} }
	}
	start := time.Unix(100, 0)
	steps := map[string]float64{"supervise": 5}
	a := Snapshot{at: start}
	b := Snapshot{at: start.Add(6 * time.Second)}

	// Unreadable /proc, unsampled commit: no new fields.
	p.writers = hold(sqlite.WriterCall{Op: "Heartbeat", Start: start, Hold: 5 * time.Second, Commit: 5 * time.Second})
	got := attrs(p.Report(a, b, steps))
	for _, k := range []string{"host_loadavg", "host_psi_io", "longest_hold_host_loadavg", "longest_hold_commit_blocked", "longest_hold_commit_wchar"} {
		assert.NotContains(t, got, "jobshop.tick."+k)
	}

	writeFile(t, dir, "proc/loadavg", "98.10 90.00 80.00 5/900 1234\n")
	writeFile(t, dir, "proc/pressure/io", psi(5))
	p.writers = hold(sqlite.WriterCall{
		Op: "Heartbeat", Start: start, Hold: 5 * time.Second, Commit: 5 * time.Second, Sampled: true,
		CommitWriteBytes: 8192, CommitWchar: 9000, HostLoad: "97.00 1 1 1/1 1", HostIOPressure: "some avg10=40.00",
		CommitBlocked: []string{"t+1: tid=7 wchan=btrfs_wait"},
	})
	got = attrs(p.Report(a, b, steps))
	assert.Equal(t, "98.10 90.00 80.00 5/900 1234", got["jobshop.tick.host_loadavg"])
	assert.Equal(t, "some avg10=0.00 avg60=0.00 avg300=0.00 total=5; full avg10=0.00 avg60=0.00 avg300=0.00 total=0", got["jobshop.tick.host_psi_io"])
	assert.Equal(t, "8192", got["jobshop.tick.longest_hold_commit_write_bytes"])
	assert.Equal(t, "9000", got["jobshop.tick.longest_hold_commit_wchar"])
	assert.Equal(t, "97.00 1 1 1/1 1", got["jobshop.tick.longest_hold_host_loadavg"])
	assert.Equal(t, "some avg10=40.00", got["jobshop.tick.longest_hold_host_psi_io"])
	assert.Contains(t, got["jobshop.tick.longest_hold_commit_blocked"], "wchan=btrfs_wait")
}
