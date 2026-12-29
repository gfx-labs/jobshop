package sqlite

import (
	"context"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Writer log (#1273). A slow tick showed 25s in one step with the writer
// pool's wait count at 8: PoolWaits says the writer was busy, not who held
// it. Every write transaction records how long it queued for the writer,
// how long it held it, and what held it when it began to queue. The
// controller reads the log for a slow tick.

// writerFloor is the queue or hold time a call needs to be kept. Most
// writes take well under it and run thousands of times a tick.
const writerFloor = 10 * time.Millisecond

// writerKeep bounds the finished calls kept.
const writerKeep = 256

// WriterCall is one use of the database writer.
type WriterCall struct {
	// Step is the supervisor step that made the call ("" outside a tick),
	// Op the store method ("Expire", "Put").
	Step, Op string
	// Collection and Key name the record a collection write is for (#1338):
	// every collection shares the Put, Update and Claim code, so Op alone
	// does not say which data held the writer. Key is empty for a call on
	// no single record.
	Collection, Key string
	// Start is when the call asked for the writer.
	Start time.Time
	// Wait is how long it queued, Hold how long it kept the writer.
	Wait, Hold time.Duration
	// Commit is the part of Hold spent in COMMIT. SQLite runs the automatic
	// WAL checkpoint (a page copy into the database file and an fsync)
	// inside the commit that pushes the WAL past wal_autocheckpoint, so a
	// long Commit with Checkpoint set is that cost, not the statements
	// (#1489).
	Commit time.Duration
	// Checkpoint is set when the database file changed during COMMIT: a WAL
	// checkpoint ran in this hold.
	Checkpoint bool
	// BGCheckpoint is set when the background checkpoint (#1517) ran, or
	// was running, during COMMIT. Its page copy and fsync share the disk
	// with the commit's, so a long Commit with this set is not a
	// checkpoint inside the commit but may still be slowed by one (#1520).
	BGCheckpoint bool
	// WALBefore and WALAfter are the WAL file's size around COMMIT.
	// WALRestart is set when the commit started the WAL over (the header's
	// salt changed: a checkpoint had finished it, so the commit wrote from
	// the start); WALTruncated when the file shrank in it, which is
	// journal_size_limit trimming it after a restart. Under
	// synchronous=NORMAL a commit does not fsync the WAL, so a restart
	// with a truncate is the file-system work a commit does beyond its
	// page writes; Go cannot time the write and the sync inside SQLite
	// separately (#1526).
	WALBefore, WALAfter      int64
	WALRestart, WALTruncated bool
	// CommitBytes is what the commit wrote to the WAL: its growth, or after
	// a restart the new file size (a lower bound when the file was also
	// trimmed). CommitSync is the time of an fsync of the WAL taken right
	// after a slow commit, with the writer already released; 0 when no
	// probe ran. The commit itself does not fsync under synchronous=NORMAL,
	// so this is what a sync of those pages costs on this disk now (#1532).
	CommitBytes int64
	CommitSync  time.Duration
	// CommitWhere is where the committing goroutine was every 250ms into
	// COMMIT, one entry per sample: the innermost frames, outward
	// ("lib.X < lib.Y < sqlite.(*tx).Commit"). A page write, a lock wait
	// and a busy-handler sleep each name a different SQLite function.
	// Empty for a commit under 250ms (#1535).
	CommitWhere []string
	// Sampled is set when COMMIT outlasted the first sample; the fields
	// below are filled only then (#1542).
	Sampled bool
	// CommitBlocked lists, per sample ("t+2: ..."), the process's threads
	// in uninterruptible sleep with their kernel wait symbol and stack,
	// where /proc lets us read them. A pwrite stuck in the file system
	// shows here; none listed means no thread was in D state.
	CommitBlocked []string
	// CommitWriteBytes and CommitWchar are the process's /proc/self/io
	// write_bytes (sent to storage) and wchar (passed to write calls)
	// growth from the first sample to the end of COMMIT, all threads: the
	// size of the process's own write traffic in that window.
	CommitWriteBytes, CommitWchar int64
	// HostLoad is /proc/loadavg and HostIOPressure /proc/pressure/io at
	// the end of the commit; "" when unreadable. Host-wide, so a stall
	// that is not ours shows here.
	HostLoad, HostIOPressure string
	// BlockedBy names the holder ("step/op") when the call began to queue,
	// or the last one to release when none held the writer then.
	BlockedBy string
	// Active is set for a call still holding the writer when read.
	Active bool
}

// Label is "step/op", or the op alone, with "[collection]" after the op
// of a collection write. The key is not in it: holders add up by label.
func (c WriterCall) Label() string {
	op := c.Op
	if c.Collection != "" {
		op += "[" + c.Collection + "]"
	}
	if c.Step == "" {
		return op
	}
	return c.Step + "/" + op
}

type writeTag struct{ collection, key string }

type writeTagKey struct{}

// withWriteTag marks the write transactions begun with ctx as for key of
// collection, for the writer log.
func withWriteTag(ctx context.Context, collection, key string) context.Context {
	return context.WithValue(ctx, writeTagKey{}, writeTag{collection, key})
}

// End is when the call let go of the writer (the read time, if Active).
func (c WriterCall) End() time.Time { return c.Start.Add(c.Wait + c.Hold) }

type writerHold struct {
	log   *writerLog
	label string
	call  WriterCall
	got   time.Time
	// end is when the writer went back to the pool, if known; probe is set
	// for a commit that wants the sync probe (#1532).
	end   time.Time
	probe bool
	// sampling, taken and cancel belong to watchCommit (#1535).
	sampling bool
	taken    int
	cancel   func()
	// ioBase is /proc/self/io write_bytes and wchar at the first sample.
	ioBase [2]int64
	ioOK   bool
}

type writerLog struct {
	mu      sync.Mutex
	active  map[*writerHold]struct{}
	prev    string // label of the last call to release
	done    []WriterCall
	nowFunc func() time.Time // tests
}

func (l *writerLog) now() time.Time {
	if l.nowFunc != nil {
		return l.nowFunc()
	}
	return time.Now()
}

// begin notes that a call asks for the writer.
func (l *writerLog) begin(ctx context.Context) *writerHold {
	h := &writerHold{log: l}
	h.call.Step, h.call.Op = store.StepOf(ctx), callerOp()
	if t, ok := ctx.Value(writeTagKey{}).(writeTag); ok {
		h.call.Collection, h.call.Key = t.collection, t.key
	}
	h.label = h.call.Label()
	h.call.Start = l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	h.call.BlockedBy = l.prev
	var oldest *writerHold
	for a := range l.active {
		if oldest == nil || a.got.Before(oldest.got) {
			oldest = a
		}
	}
	if oldest != nil {
		h.call.BlockedBy = oldest.label
	}
	return h
}

// acquired notes that the call got the writer.
func (h *writerHold) acquired() {
	l := h.log
	h.got = l.now()
	h.call.Wait = h.got.Sub(h.call.Start)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active == nil {
		l.active = map[*writerHold]struct{}{}
	}
	l.active[h] = struct{}{}
}

// release notes that the call let go; an unacquired call (the pool
// refused it) is dropped.
func (h *writerHold) release() {
	l := h.log
	l.mu.Lock()
	defer l.mu.Unlock()
	end := h.end
	if end.IsZero() {
		end = l.now()
	}
	if _, ok := l.active[h]; !ok {
		return
	}
	delete(l.active, h)
	h.call.Hold = end.Sub(h.got)
	l.prev = h.label
	if h.call.Wait < writerFloor && h.call.Hold < writerFloor && !h.call.Checkpoint {
		return
	}
	l.done = append(l.done, h.call)
	if len(l.done) > 2*writerKeep {
		l.done = append([]WriterCall(nil), l.done[len(l.done)-writerKeep:]...)
	}
}

// calls returns the kept calls, finished and active, oldest first.
func (l *writerLog) calls() []WriterCall {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	out := append([]WriterCall(nil), l.done[max(0, len(l.done)-writerKeep):]...)
	for h := range l.active {
		c := h.call
		c.Hold, c.Active = now.Sub(h.got), true
		out = append(out, c)
	}
	return out
}

// WriterCalls returns the recent calls that queued for the writer or held
// it for at least 10ms, with the calls holding it now. The controller reads
// it for a slow tick (#1273).
func (s *Store) WriterCalls() []WriterCall { return s.wlog.calls() }

// callerOp names the store method that began the write: the outermost
// function of this package on the stack, with closure suffixes cut. The
// store interface has dozens of write methods; naming each at its call
// site would touch every one.
func callerOp() string {
	var pcs [32]uintptr
	n := runtime.Callers(3, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	op := ""
	for {
		f, more := frames.Next()
		if strings.Contains(f.Function, "/store/sqlite.") || strings.Contains(f.Function, "/store/internal/ticketstore.") {
			op = f.Function
		}
		if !more {
			break
		}
	}
	// ".../store/sqlite.(*Store).Expire.func1" -> "Expire"
	// ".../store/internal/ticketstore.(*collection).Put" -> "(*collection).Put"
	switch {
	case strings.Contains(op, "/store/sqlite."):
		_, op, _ = strings.Cut(op, "/store/sqlite.")
	case strings.Contains(op, "/store/internal/ticketstore."):
		_, op, _ = strings.Cut(op, "/store/internal/ticketstore.")
	default:
		return "unknown"
	}
	op = strings.TrimPrefix(op, "(*Store).")
	op = strings.TrimPrefix(op, "(*Core).")
	if i := strings.Index(op, ".func"); i >= 0 {
		op = op[:i]
	}
	return op
}

// dbStamp identifies the database file's content version. Only a WAL
// checkpoint (or the close of the last connection) writes the file, so a
// change across COMMIT means a checkpoint ran in it.
type dbStamp struct {
	mod  time.Time
	size int64
}

func stampDB(path string) dbStamp {
	if path == "" {
		return dbStamp{}
	}
	fi, err := os.Stat(path)
	if err != nil {
		return dbStamp{}
	}
	return dbStamp{fi.ModTime(), fi.Size()}
}

// walState is the WAL file's size and the salt in its header. SQLite
// changes the salt when it restarts the log, so a different salt across a
// commit means the commit restarted it. A missing or short file gives zero.
type walState struct {
	size int64
	salt [8]byte
}

func readWAL(path string) walState {
	if path == "" {
		return walState{}
	}
	f, err := os.Open(path + walSuffix)
	if err != nil {
		return walState{}
	}
	defer func() { _ = f.Close() }()
	var st walState
	if fi, err := f.Stat(); err == nil {
		st.size = fi.Size()
	}
	// WAL header: magic, version, page size, checkpoint sequence, then
	// salt-1 and salt-2 at bytes 16 to 23.
	var hdr [24]byte
	if n, _ := f.ReadAt(hdr[:], 0); n == len(hdr) {
		copy(st.salt[:], hdr[16:])
	}
	return st
}

// commitSyncFloor is the COMMIT time from which the writer log times an
// fsync of the WAL (#1532). Most commits take milliseconds; the probe is for
// the rare second-long one.
const commitSyncFloor = 250 * time.Millisecond

// syncFile times an fsync of the WAL file at path; 0 when it cannot be
// opened or synced.
func syncFile(path string) time.Duration {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return 0
	}
	defer func() { _ = f.Close() }()
	start := time.Now()
	if err := f.Sync(); err != nil {
		return 0
	}
	return time.Since(start)
}

// ended notes that the writer went back to the pool, so the work the call
// does after it (the sync probe) is not part of the hold.
func (h *writerHold) ended() {
	h.log.mu.Lock()
	defer h.log.mu.Unlock()
	h.end = h.log.now()
}

// syncProbe times an fsync of the WAL after a commit that took at least
// the floor, and records it on the call. It runs after the writer is
// released, so it queues nobody.
func (h *writerHold) syncProbe(sync func(string) time.Duration, dbPath string) {
	h.log.mu.Lock()
	want := h.probe
	h.log.mu.Unlock()
	if !want || dbPath == "" || sync == nil {
		return
	}
	d := sync(dbPath + walSuffix)
	h.log.mu.Lock()
	defer h.log.mu.Unlock()
	h.call.CommitSync = d
}

// committed records how long COMMIT took and whether the database file
// changed in it; bg is set when the background checkpoint overlapped.
// before and after are the WAL's state around the commit. A commit of at
// least syncFloor asks for the sync probe.
func (h *writerHold) committed(start time.Time, syncFloor time.Duration, checkpoint, bg bool, before, after walState) {
	l := h.log
	d := l.now().Sub(start)
	l.mu.Lock()
	defer l.mu.Unlock()
	h.call.Commit, h.call.Checkpoint, h.call.BGCheckpoint = d, checkpoint, bg
	h.call.WALBefore, h.call.WALAfter = before.size, after.size
	h.call.WALRestart = before.salt != ([8]byte{}) && after.salt != before.salt
	h.call.WALTruncated = after.size < before.size
	h.call.CommitBytes = max(after.size-before.size, 0)
	if h.call.WALRestart {
		h.call.CommitBytes = after.size
	}
	h.probe = d >= syncFloor
}
