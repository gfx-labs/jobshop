package sqlite

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// Where a slow COMMIT spends its time (#1535). #1532 showed a 1.3s commit
// of 78KB whose WAL fsync probe took 0.05s, no checkpoint ran and the WAL
// did not restart. SQLite is transpiled to Go here, so a goroutine dump
// taken while COMMIT runs names the SQLite function it is in (a page
// write, a lock wait, a sleep in the busy handler). A timer samples the
// committing goroutine every commitSampleEvery until COMMIT returns; a
// fast commit stops the timer before it fires and takes no sample.

const (
	// commitSampleEvery is the COMMIT time of the first sample and the gap
	// between samples.
	commitSampleEvery = 250 * time.Millisecond
	// commitSamplesKept bounds the samples of one commit.
	commitSamplesKept = 6
	// commitFrames bounds the frames kept from one sample.
	commitFrames = 12
)

// commitSampler takes the samples. Tests replace it.
type commitSampler struct {
	// after runs f once after d and returns a function that cancels it.
	after func(d time.Duration, f func()) (cancel func())
	// stack returns the committing goroutine's frames, innermost first.
	stack func() string
	every time.Duration
	// proc reads /proc for the kernel-side evidence of a slow commit
	// (#1542); the zero value reads nothing.
	proc procReader
}

func newCommitSampler() commitSampler {
	return commitSampler{
		after: func(d time.Duration, f func()) func() {
			t := time.AfterFunc(d, f)
			return func() { t.Stop() }
		},
		stack: commitStack,
		every: commitSampleEvery,
		proc:  procReader{os.DirFS("/proc")},
	}
}

// watchCommit starts sampling the commit that follows. The returned
// function ends it; call it as COMMIT returns.
func (h *writerHold) watchCommit(w commitSampler) (stop func()) {
	if w.after == nil || w.stack == nil {
		return func() {}
	}
	l := h.log
	l.mu.Lock()
	h.sampling = true
	l.mu.Unlock()
	var next func()
	next = func() {
		wb, wc, ioOK := w.proc.selfIO()
		blocked := w.proc.blocked()
		st := w.stack() // outside the lock: it stops the world
		l.mu.Lock()
		if !h.sampling {
			l.mu.Unlock()
			return
		}
		h.taken++
		if st != "" {
			h.call.CommitWhere = append(h.call.CommitWhere, st)
		}
		for _, b := range blocked {
			h.call.CommitBlocked = append(h.call.CommitBlocked, "t+"+strconv.Itoa(h.taken)+": "+b)
		}
		if h.taken == 1 && ioOK {
			h.ioBase, h.ioOK = [2]int64{wb, wc}, true
		}
		more := h.taken < commitSamplesKept
		l.mu.Unlock()
		if more {
			c := w.after(w.every, next)
			l.mu.Lock()
			h.cancel = c
			l.mu.Unlock()
		}
	}
	c := w.after(w.every, next)
	l.mu.Lock()
	if h.cancel == nil {
		h.cancel = c
	}
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		h.sampling = false
		c := h.cancel
		sampled := h.taken > 0
		l.mu.Unlock()
		if c != nil {
			c()
		}
		if !sampled {
			return
		}
		// A commit that outlasted the first sample: the host's state now,
		// and what this process wrote since that sample.
		load, pressure := w.proc.host()
		wb, wc, ok := w.proc.selfIO()
		l.mu.Lock()
		defer l.mu.Unlock()
		h.call.Sampled = true
		h.call.HostLoad, h.call.HostIOPressure = load, pressure
		if ok && h.ioOK {
			h.call.CommitWriteBytes, h.call.CommitWchar = wb-h.ioBase[0], wc-h.ioBase[1]
		}
	}
}

// commitStack dumps every goroutine and returns the frames of the one in
// a write transaction's COMMIT.
func commitStack() string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) || len(buf) >= 64<<20 {
			return parseCommitStack(string(buf[:n]))
		}
		buf = make([]byte, 2*len(buf))
	}
}

// parseCommitStack finds the goroutine inside (*Store).txOnce and
// (*Tx).Commit in a runtime.Stack dump and returns its innermost frames,
// outward to database/sql, as "a < b < c" with package paths cut to the
// last element. "" when no goroutine is in a commit.
func parseCommitStack(dump string) string {
	for block := range strings.SplitSeq(dump, "\n\n") {
		if !strings.Contains(block, "(*Store).txOnce") || !strings.Contains(block, "(*Tx).Commit") {
			continue
		}
		var frames []string
		for line := range strings.SplitSeq(block, "\n") {
			if line == "" || line[0] == '\t' || line[0] == ' ' ||
				strings.HasPrefix(line, "goroutine ") || strings.HasPrefix(line, "created by ") {
				continue
			}
			if strings.HasPrefix(line, "database/sql.") {
				break
			}
			frames = append(frames, shortFrame(line))
			if len(frames) == commitFrames {
				break
			}
		}
		return strings.Join(frames, " < ")
	}
	return ""
}

// shortFrame cuts the argument list and the import path of a frame line:
// "modernc.org/sqlite/lib.Xpwrite(0x1, 0x2)" is "lib.Xpwrite".
func shortFrame(line string) string {
	if i := strings.LastIndex(line, "("); i > 0 && strings.HasSuffix(line, ")") {
		line = line[:i]
	}
	if i := strings.LastIndex(line, "/"); i >= 0 {
		line = line[i+1:]
	}
	return line
}
