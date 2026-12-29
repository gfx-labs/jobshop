package sqlite

import (
	"io/fs"
	"strconv"
	"strings"
)

// What a slow COMMIT is blocked on in the kernel (#1542). #1541's stack
// samples of a 3.7 to 5.9s commit all ended in Xpwrite: the write syscall
// was the wait, with no fsync, no checkpoint and quiet cgroup PSI. These
// reads say what the thread waited for. Go does not say which OS thread a
// goroutine is on, so a sample looks at every thread of the process in
// uninterruptible sleep (state D), the state of a thread blocked in the
// file system. Everything is read from /proc only while a commit is slow;
// a file that is missing or unreadable (no permission for the kernel
// stack) is skipped.

const (
	// blockedPerSample bounds the threads kept from one sample.
	blockedPerSample = 3
	// blockedFrames bounds the kernel frames kept per thread.
	blockedFrames = 8
)

// procReader reads /proc. fsys is rooted at /proc, so a test can give a
// fstest.MapFS; nil reads nothing.
type procReader struct{ fsys fs.FS }

func (p procReader) read(name string) (string, bool) {
	if p.fsys == nil {
		return "", false
	}
	b, err := fs.ReadFile(p.fsys, name)
	if err != nil {
		return "", false
	}
	return string(b), true
}

// blocked describes the threads of this process in state D, as
// "tid=<tid> wchan=<symbol> stack=<frame> < <frame>", wchan and stack only
// when readable.
func (p procReader) blocked() []string {
	if p.fsys == nil {
		return nil
	}
	ents, err := fs.ReadDir(p.fsys, "self/task")
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range ents {
		tid := e.Name()
		stat, ok := p.read("self/task/" + tid + "/stat")
		if !ok || threadState(stat) != 'D' {
			continue
		}
		s := "tid=" + tid
		if w, ok := p.read("self/task/" + tid + "/wchan"); ok && strings.TrimSpace(w) != "" {
			s += " wchan=" + strings.TrimSpace(w)
		}
		if k, ok := p.read("self/task/" + tid + "/stack"); ok {
			if st := kernelStack(k); st != "" {
				s += " stack=" + st
			}
		}
		out = append(out, s)
		if len(out) == blockedPerSample {
			break
		}
	}
	return out
}

// threadState is the state letter of a /proc/<pid>/task/<tid>/stat line:
// the first field after the command, which is in parentheses and may hold
// spaces and parentheses itself. 0 when the line is not in that shape.
func threadState(stat string) byte {
	i := strings.LastIndex(stat, ") ")
	if i < 0 || i+2 >= len(stat) {
		return 0
	}
	return stat[i+2]
}

// kernelStack turns /proc/<pid>/task/<tid>/stack ("[<0>] fn+0x1a/0x90"
// per line, innermost first) into "fn < fn", offsets cut.
func kernelStack(s string) string {
	var frames []string
	for line := range strings.SplitSeq(s, "\n") {
		line = strings.TrimSpace(line)
		if i := strings.Index(line, "] "); strings.HasPrefix(line, "[<") && i >= 0 {
			line = line[i+2:]
		}
		if i := strings.IndexByte(line, '+'); i >= 0 {
			line = line[:i]
		}
		if line == "" {
			continue
		}
		frames = append(frames, line)
		if len(frames) == blockedFrames {
			break
		}
	}
	return strings.Join(frames, " < ")
}

// selfIO returns write_bytes (bytes sent to storage) and wchar (bytes
// passed to write calls) from /proc/self/io.
func (p procReader) selfIO() (writeBytes, wchar int64, ok bool) {
	s, got := p.read("self/io")
	if !got {
		return 0, 0, false
	}
	var haveW, haveC bool
	for line := range strings.SplitSeq(s, "\n") {
		k, v, cut := strings.Cut(line, ":")
		if !cut {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			continue
		}
		switch k {
		case "write_bytes":
			writeBytes, haveW = n, true
		case "wchar":
			wchar, haveC = n, true
		}
	}
	return writeBytes, wchar, haveW && haveC
}

// host returns the load average line and the system-wide io pressure
// ("some ...; full ..."), "" for one that cannot be read.
func (p procReader) host() (load, ioPressure string) {
	if s, ok := p.read("loadavg"); ok {
		load = strings.TrimSpace(s)
	}
	if s, ok := p.read("pressure/io"); ok {
		ioPressure = strings.Join(strings.Split(strings.TrimSpace(s), "\n"), "; ")
	}
	return load, ioPressure
}
