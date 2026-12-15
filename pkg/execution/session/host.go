// Package session is the session host mechanics under the controller
// (JOB-146, JOB-167): host liveness and stop, the processes an agent
// leaves behind, the shell probe, starting a detached host, mapped homes,
// slot allocation, host connect, the ACP client and traffic, and the
// spec.json a host reads. It builds on acphost and the sandbox package
// and holds no ticket, pool or session state: callers pass directories,
// ids and specs. The controller decides when to call it and keeps every
// durable transition. Hook and step commands do not use this package.
package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
)

// HostStopWait is how long StopDetached waits for a host after SIGTERM
// before it sends SIGKILL, as the controller calls it.
const HostStopWait = 10 * time.Second

// procWait is how long StopProcs waits for processes to exit after SIGTERM.
const procWait = 5 * time.Second

// A session host records itself as a proc supervisor (#904): its pid in
// supervisor.pid, and supervisor.lock flocked while it runs. acphost
// StartDetached and in-process hosts both write them.

// HostAlive reports whether a host runs for the session in dir.
func HostAlive(dir string) bool {
	d, err := proc.Open(dir)
	return err == nil && d.Running()
}

// HostPid is the pid of the host recorded in dir, running or not, or 0.
func HostPid(dir string) int {
	d, err := proc.Open(dir)
	if err != nil {
		return 0
	}
	return d.Pid
}

// StopDetached stops the host recorded in dir: SIGTERM through proc's
// Stop (the host forwards it to the agent's group), a wait on
// supervisor.lock, SIGKILL after wait. It reports whether a host was
// running.
func StopDetached(dir string, wait time.Duration) bool {
	d, err := proc.Open(dir)
	if err != nil || d.Pid <= 1 || !d.Running() {
		return false
	}
	_ = d.Stop()
	// Wait returns when supervisor.lock is released or the timeout ends.
	// Its error (no exit.json, timeout) does not matter: Running decides
	// the SIGKILL. A timed-out Wait leaves its flock goroutine until the
	// host exits, which the SIGKILL brings (acphost#227, #1229).
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	_, _ = d.Wait(ctx)
	cancel()
	if d.Running() {
		_ = syscall.Kill(d.Pid, syscall.SIGKILL)
	}
	return true
}

// StopProcs stops processes that still carry the session's env after its
// host is gone. Agents may start a detached daemon (jcode `acp --socket`
// runs tools in a `jcode serve` outside the host's process group); it
// keeps the env it started with, so without this a refreshed session
// still runs tools with the old PATH (#111).
func StopProcs(dir string) {
	if dir == "" {
		return
	}
	pids := sessionProcs(dir)
	for _, p := range pids {
		_ = syscall.Kill(p, syscall.SIGTERM)
	}
	deadline := time.Now().Add(procWait)
	for len(pids) > 0 && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
		pids = slices.DeleteFunc(pids, procGone)
	}
	for _, p := range pids {
		_ = syscall.Kill(p, syscall.SIGKILL)
	}
}

// procGone reports whether pid has exited. A zombie counts as gone:
// kill(pid, 0) succeeds on it until its parent reaps it, and a detached
// daemon's parent (init or a subreaper) may take a while, which held
// every env refresh for the full 5s deadline (#433).
func procGone(pid int) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return syscall.Kill(pid, 0) != nil
	}
	// The state follows the parenthesized command, which may hold spaces.
	i := bytes.LastIndexByte(b, ')')
	return i >= 0 && i+2 < len(b) && (b[i+2] == 'Z' || b[i+2] == 'X')
}

// sessionProcs lists processes whose environ has the JOBSHOP_SOCKET the
// controller gives agents of the session in dir (unique per root, unlike
// the session id). Linux only; elsewhere it finds none.
func sessionProcs(dir string) []int {
	want := []byte("JOBSHOP_SOCKET=" + filepath.Join(dir, "cli.sock"))
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	self := os.Getpid()
	var out []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 1 || pid == self {
			continue
		}
		env, err := os.ReadFile(filepath.Join("/proc", e.Name(), "environ"))
		if err != nil {
			continue
		}
		for _, kv := range bytes.Split(env, []byte{0}) {
			if bytes.Equal(kv, want) {
				out = append(out, pid)
				break
			}
		}
	}
	return out
}

// Placement is where a new session host starts.
type Placement = sandbox.HostPlacement

// StartDetached starts the session host for dir as this binary re-exec'd
// in its own session (acphost.StartDetached, #904), with env as its
// environment. It returns once the agent started; a setup failure is a
// *host.SpawnError, and host.Permanent sees through it.
//
// The host goes in the sessions slice or cgroup, so its load counts
// against the sessions cap and not the controller's share (JOB-91), and
// with systemd outside the controller's unit (#992). A placement that
// cannot be used leaves the host in the controller's cgroup, as before,
// and logs it.
func StartDetached(id, dir string, env []string, p Placement, log *slog.Logger) (*proc.Detached, error) {
	switch {
	case p.Systemd:
		d, err := host.StartDetached(dir, env, host.InScope(p.Slice))
		var se *host.SpawnError
		if err == nil || errors.As(err, &se) {
			// A SpawnError is the agent's setup, not the scope: a start
			// without the scope would fail the same way.
			return d, err
		}
		// The scope could not be started (no manager, or this process is
		// outside its manager's tree).
		log.Warn("session host stays in the controller cgroup", "session", id, "slice", p.Slice, "err", err)
	case p.Cgroup != "":
		d, err := host.StartDetached(dir, env, host.InCgroup(p.Cgroup))
		var pe *fs.PathError
		if err == nil || !errors.As(err, &pe) || pe.Path != p.Cgroup {
			return d, err
		}
		// InCgroup fails the start when the cgroup cannot be opened.
		log.Warn("session host stays in the controller cgroup", "session", id, "err", err)
	}
	return host.StartDetached(dir, env)
}

// Background jobs (JOB-70). An agent that starts a long command in the
// background and then releases its ticket looks idle to the controller,
// and ending the session (scale down, idle timeout) kills the command
// with the host's process tree. Before ending an idle session the
// runner checks the agent for such jobs and keeps the session while
// they run, for at most one lease.

// helperComms are sandbox and network helpers that sit between the
// agent pid and the agent; they are not jobs.
var helperComms = map[string]bool{"bwrap": true, "pasta": true, "passt": true, "pasta.avx2": true}

// BackgroundJobs lists the command lines of agentPid's descendants that
// are not the agent itself: processes whose executable differs from
// agentPid's and is not a sandbox helper or the host binary. Between
// turns an agent runs no tools, so anything left is a job it started
// and did not wait for. Nil when agentPid is unknown or /proc is
// unreadable.
func BackgroundJobs(agentPid int, hostExe string) []string {
	if agentPid <= 0 {
		return nil
	}
	children := childMap()
	self := exeOf(agentPid)
	var out []string
	stack := []int{agentPid}
	for len(stack) > 0 {
		p := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, c := range children[p] {
			stack = append(stack, c)
			if isAgentProc(c, self, hostExe) {
				continue
			}
			out = append(out, cmdlineOf(c))
		}
	}
	return out
}

// isAgentProc reports whether pid is part of the agent rather than a job:
// the agent's own executable (a wrapper and its child), the host binary
// (sandbox init) or a sandbox helper.
func isAgentProc(pid int, agentExe, hostExe string) bool {
	exe := exeOf(pid)
	if exe != "" && (exe == agentExe || (hostExe != "" && filepath.Base(exe) == filepath.Base(hostExe))) {
		return true
	}
	return helperComms[commOf(pid)]
}

// childMap reads every process's parent from /proc.
func childMap() map[int][]int {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	m := map[int][]int{}
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		if pp := ppidOf(pid); pp > 0 {
			m[pp] = append(m[pp], pid)
		}
	}
	return m
}

func ppidOf(pid int) int {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return 0
	}
	// The command name is in parentheses and may hold spaces.
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return 0
	}
	f := strings.Fields(s[i+1:])
	if len(f) < 2 {
		return 0
	}
	pp, _ := strconv.Atoi(f[1])
	return pp
}

func exeOf(pid int) string {
	p, _ := os.Readlink("/proc/" + strconv.Itoa(pid) + "/exe")
	return strings.TrimSuffix(p, " (deleted)")
}

func commOf(pid int) string {
	b, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/comm")
	return strings.TrimSpace(string(b))
}

func cmdlineOf(pid int) string {
	b, _ := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline")
	s := strings.TrimSpace(strings.ReplaceAll(string(b), "\x00", " "))
	if len(s) > 200 {
		s = s[:200]
	}
	if s == "" {
		s = commOf(pid)
	}
	return strconv.Itoa(pid) + " " + s
}
