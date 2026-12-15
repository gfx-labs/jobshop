package control_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/cgroup"
	"github.com/gfx-labs/acphost/pkg/proc"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// The test binary is also the session host and the agent, so the test runs
// the real process tree: controller -> host -> agent.
func TestMain(m *testing.M) {
	// The controller starts detached hosts as this binary (#904).
	host.MaybeChild(session.HostOptions("")...)
	if len(os.Args) >= 2 && os.Args[1] == "fake-daemon" {
		// Record this process and the env it holds, then live on.
		line := fmt.Sprintf("%d %s\n", os.Getpid(), os.Getenv("DEPLOY"))
		if f, err := os.OpenFile("daemons", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
			_, _ = f.WriteString(line)
			_ = f.Close()
		}
		awaitSignal()
		os.Exit(0)
	}
	if len(os.Args) >= 2 && os.Args[1] == "fake-agent" {
		sandboxProbe()
		isolationProbe()
		homeProbe()
		recordCwd()
		fakeAgent()
		os.Exit(0)
	}
	if len(os.Args) >= 3 && os.Args[1] == "hold-lock" {
		holdLock(os.Args[2])
		os.Exit(0)
	}
	if len(os.Args) >= 2 && filepath.Base(os.Args[0]) == "jobshop" && os.Args[1] == "version" {
		// A command step calling the controller's binary by name (#669).
		fmt.Println("jobshop test-version")
		os.Exit(0)
	}
	noRaceExitSleep()
	// Like the unit's DelegateSubgroup=controller (JOB-21): move into a
	// leaf before any test spawns hosts, or a later controller cannot
	// enable cpu/memory/pids (a cgroup with processes in it is busy).
	if info, err := cgroup.Delegated(); err == nil && info.Writable && filepath.Base(info.Path) != "controller" {
		_, _ = cgroup.SetupDelegation(info.Path, []string{"cpu", "memory", "pids"})
	}
	os.Exit(m.Run())
}

// holdLock poses as a host for dir: takes its supervisor lock, writes its
// pid, says "ready" on stdout, and waits to be signalled. The test waits
// on that line, not on polling the lock, so a helper that fails says why
// (#480).
func holdLock(dir string) {
	stubborn := os.Getenv("HOLD_LOCK_IGNORE_TERM") != ""
	if stubborn {
		// A host that does not stop on SIGTERM: only SIGKILL ends it.
		// Before "ready", so the test's SIGTERM cannot beat it.
		signal.Ignore(syscall.SIGTERM)
	}
	f, err := os.Create(filepath.Join(dir, proc.LockFile))
	if err == nil {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, proc.SupervisorPidFile), strconv.AppendInt(nil, int64(os.Getpid()), 10), 0o600)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "hold-lock:", err)
		os.Exit(1)
	}
	fmt.Println("ready")
	if stubborn {
		<-time.After(time.Minute)
	} else {
		awaitSignal()
	}
	// Without this f is unreachable after Flock: under load the GC runs
	// its finalizer, closing the fd and dropping the lock, so the host
	// no longer looks alive (JOB-46).
	runtime.KeepAlive(f)
}

// lastMessageLine is the last line of the last <message> in a delivered
// prompt, the way the fake agent echoes what it was told.
func lastMessageLine(text string) string {
	text = strings.TrimSuffix(strings.TrimSpace(text), "</messages>")
	text = strings.TrimSuffix(strings.TrimSpace(text), "</message>")
	if i := strings.LastIndex(text, "<message from="); i >= 0 {
		if j := strings.Index(text[i:], "\">"); j >= 0 {
			text = text[i+j+2:]
		}
	}
	return text[strings.LastIndex(text, "\n")+1:]
}

// awaitSignal blocks a helper process until it is signalled. The minute
// is a backstop so a helper whose test died does not outlive it for long;
// no test waits on it.
func awaitSignal() {
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	select {
	case <-sig:
	case <-time.After(time.Minute):
	}
}

func writeMarker(t *testing.T, root config.Root, name string) {
	t.Helper()
	testutil.WriteFile(t, filepath.Join(root.Dir, name), nil, 0o600)
}

func waitTurnStarted(t *testing.T, root config.Root) {
	t.Helper()
	passEventually(t, root.Dir, func() bool {
		_, err := os.Stat(filepath.Join(root.Dir, "started"))
		return err == nil
	}, "agent did not start a turn")
}

func hostPidOf(t *testing.T, dir string) int {
	t.Helper()
	d, err := proc.Open(dir)
	if err != nil {
		return 0
	}
	return d.Pid
}

// hostRunning reports whether a host holds the session dir's supervisor
// lock (#904).
func hostRunning(dir string) bool {
	d, err := proc.Open(dir)
	return err == nil && d.Running()
}

func waitHostRespawn(t *testing.T, root config.Root, sdir string, oldPid int) int {
	t.Helper()
	var pid int
	passEventually(t, root.Dir, func() bool {
		pid = hostPidOf(t, sdir)
		return pid != 0 && pid != oldPid && hostRunning(sdir)
	}, "host respawned")
	return pid
}

func readPrompts(t *testing.T, root config.Root) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root.Dir, "prompts"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	var out []string
	for line := range strings.Lines(string(b)) {
		var s string
		if json.Unmarshal([]byte(line), &s) == nil {
			out = append(out, s)
		}
	}
	return out
}

// initGitRepo creates a git repository on branch master with one empty commit.
func initGitRepo(t *testing.T, dir string) string {
	t.Helper()
	for _, args := range [][]string{
		{"init", "-q", "-b", "master", dir},
		{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "init"},
	} {
		out, err := exec.Command("git", args...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	return dir
}

// poolRoot writes a root with one fake-agent pool. start runs a controller
// and returns a func that stops it (leaving sessions running). Hosts run
// in-process (controltest.InProcHosts) unless the test uses poolRootReal.
func poolRoot(t *testing.T, idle string) (config.Root, func() func()) {
	return poolRootOpt(t, idle, control.Options{})
}

// realHosts in Options.Hosts asks poolRootOpt for detached host processes.
// Tests about the process tree use it: restart and adopt, crash and
// quarantine, sandbox, env refresh, stuck and busy, and any test that
// detects a respawn by a new host pid (an in-process host has the test's).
type realHosts struct{}

func (realHosts) Start(string) error { return errors.New("realHosts is a marker") }
func (realHosts) Stop(string) bool   { return false }

// poolRootReal is poolRoot with real controller -> host -> agent trees.
func poolRootReal(t *testing.T, idle string) (config.Root, func() func()) {
	return poolRootOpt(t, idle, control.Options{Hosts: realHosts{}})
}

func poolRootOpt(t *testing.T, idle string, opt control.Options) (config.Root, func() func()) {
	// Each root has its own dir, sockets and hosts; the race build spends
	// ~1s per host spawn, so serial runs are mostly waiting.
	t.Parallel()
	t.Helper()
	dir := controltest.ShortDir(t)
	root := config.Root{Dir: dir}
	cfg := fmt.Sprintf("projects:\n  js: {}\nagents:\n  fake:\n    command: %q\n    args: [fake-agent]\npools:\n  dev:\n    project: js\n    agent: fake\n    max_sessions: 1\n    idle_timeout: %s\n    dir: %q\n", os.Args[0], idle, dir)
	testutil.WriteText(t, filepath.Join(dir, config.FileName), cfg)
	// The controller reads time through its clock, so backoffs, restart
	// delays and idle polls run on fake time that passEventually and
	// advance step (JOB-73). A test that passes its own Clock keeps it.
	if opt.Clock == nil {
		clk := clock.NewFake(time.Now())
		fakeClocks.Store(dir, clk)
		opt.Clock = clk
	}
	var inproc *controltest.InProcHosts
	switch opt.Hosts.(type) {
	case realHosts:
		opt.Hosts = nil
	case nil:
		inproc = controltest.NewInProcHosts()
		opt.Hosts = inproc
	}
	start := func() func() {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		opt = withPass(dir, opt)
		opt.Tick = time.Hour
		if opt.HostExe == "" {
			opt.HostExe = os.Args[0]
		}
		if opt.Log == nil {
			opt.Log = testLog(t)
		}
		if opt.Backoff == 0 {
			opt.Backoff = 100 * time.Millisecond
		}
		if opt.Poll == 0 {
			opt.Poll = 50 * time.Millisecond
		}
		if opt.RestartDelay == 0 {
			opt.RestartDelay = 50 * time.Millisecond
		}
		if opt.MessagePoll == 0 {
			opt.MessagePoll = 50 * time.Millisecond
		}
		go func() {
			done <- control.Run(ctx, root, opt)
		}()
		return func() { cancel(); assert.NoError(t, <-done) }
	}
	t.Cleanup(func() {
		// Stop leftover hosts so the test leaves no processes behind.
		if inproc != nil {
			inproc.StopAll()
		}
		entries, _ := os.ReadDir(root.SessionDir(""))
		var pids []int
		for _, e := range entries {
			if b, err := os.ReadFile(filepath.Join(root.SessionDir(e.Name()), proc.SupervisorPidFile)); err == nil {
				var p int
				// An in-process host's pid is this process.
				if _, err := fmt.Sscan(string(b), &p); err == nil && p > 1 && p != selfPid {
					if syscall.Kill(p, syscall.SIGTERM) == nil {
						pids = append(pids, p)
					}
				}
			}
		}
		// Wait for the hosts to go before removing their dirs.
		assert.Eventually(t, func() bool {
			for _, p := range pids {
				b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p))
				if err == nil && !strings.Contains(string(b), ") Z ") {
					return false
				}
			}
			return true
		}, dialWait, 20*time.Millisecond)
	})
	return root, start
}

// recordCwd appends "<cwd>\t<git common dir>" to the file named by the
// agent's second argument, when there is one. A test reads it after the
// session ended: its worktree is gone once the pool scales the session
// down, so `git worktree list` cannot show where it worked.
func recordCwd() {
	if len(os.Args) < 3 {
		return
	}
	cwd, err := os.Getwd()
	if err != nil {
		return
	}
	common, _ := exec.Command("git", "rev-parse", "--path-format=absolute", "--git-common-dir").Output()
	if f, err := os.OpenFile(os.Args[2], os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
		_, _ = fmt.Fprintf(f, "%s\t%s\n", cwd, strings.TrimSpace(string(common)))
		_ = f.Close()
	}
}

// fakeAgent speaks ACP on stdio and closes each prompted ticket.
func fakeAgent() {
	a := &agent{
		known: map[acp.SessionId]bool{}, cancel: make(chan struct{}, 1),
		cur: map[string]string{"model": "default-model", "reasoning_effort": "medium"},
	}
	conn := acp.NewAgentSideConnection(a, os.Stdout, os.Stdin)
	a.conn.Store(conn)
	<-conn.Done()
}

type agent struct {
	n      int
	conn   atomic.Pointer[acp.AgentSideConnection] // set after the connection starts serving
	known  map[acp.SessionId]bool                  // created or loaded in this process
	cancel chan struct{}
	cur    map[string]string // config option values (#304)
	busy   atomic.Bool       // a prompt is running
	mu     sync.Mutex        // guards cur
}

func (a *agent) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	// A "shellenv" file asks the agent to record what its tool shell
	// sees (#780): a `bash -c` child, as agents run tools.
	if _, err := os.Stat("shellenv"); err == nil {
		out, err := exec.Command("bash", "-c", `echo "$PATH|$JOBSHOP_SESSION"`).CombinedOutput()
		if err != nil {
			out = append(out, []byte(" error: "+err.Error())...)
		}
		// Renamed into place: the test reads the file as soon as it exists,
		// and WriteFile alone leaves it empty for a moment.
		if os.WriteFile("shellenv.tmp", out, 0o600) == nil {
			_ = os.Rename("shellenv.tmp", "shellenv.out")
		}
	}
	// A "daemon" file makes the agent start a detached helper that keeps
	// the agent's env, like jcode's `serve` daemon behind `acp --socket`.
	if _, err := os.Stat("daemon"); err == nil {
		cmd := exec.Command(os.Args[0], "fake-daemon")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		_ = cmd.Start()
	}
	// A "noload" file makes the agent one that cannot load sessions.
	_, err := os.Stat("noload")
	return acp.InitializeResponse{
		ProtocolVersion:   acp.ProtocolVersionNumber,
		AgentCapabilities: acp.AgentCapabilities{LoadSession: err != nil},
	}, nil
}

func (a *agent) NewSession(context.Context, acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	a.n++
	id := acp.SessionId(fmt.Sprintf("s%d", a.n))
	a.known[id] = true
	return acp.NewSessionResponse{SessionId: id, ConfigOptions: a.configOptions()}, nil
}

// configOptions advertises model and reasoning_effort when a "configopts"
// file exists, like jcode (#304).
func (a *agent) configOptions() []acp.SessionConfigOption {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.configOptionsLocked()
}

func (a *agent) configOptionsLocked() []acp.SessionConfigOption {
	if _, err := os.Stat("configopts"); err != nil {
		return nil
	}
	var out []acp.SessionConfigOption
	for _, id := range []string{"model", "reasoning_effort"} {
		vals := acp.SessionConfigSelectOptionsUngrouped{{Name: a.cur[id], Value: acp.SessionConfigValueId(a.cur[id])}}
		out = append(out, acp.SessionConfigOption{Select: &acp.SessionConfigOptionSelect{
			Id: acp.SessionConfigId(id), Name: id, Type: "select", CurrentValue: acp.SessionConfigValueId(a.cur[id]),
			Options: acp.SessionConfigSelectOptions{Ungrouped: &vals},
		}})
	}
	return out
}

func (a *agent) LoadSession(_ context.Context, p acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	// A "loadfail" file makes session/load fail, like a lost transcript.
	if _, err := os.Stat("loadfail"); err == nil {
		return acp.LoadSessionResponse{}, &acp.RequestError{Code: -32603, Message: "session not found"}
	}
	a.known[p.SessionId] = true
	return acp.LoadSessionResponse{ConfigOptions: a.configOptions()}, nil
}

func (a *agent) Prompt(ctx context.Context, p acp.PromptRequest) (acp.PromptResponse, error) {
	// A "forget" file makes the agent lose its sessions once, like jcode
	// after a restart it did not reload (JOB-65). With "towa" in it the
	// prompt fails the way towa reports it (JOB-214).
	towa := false
	if b, err := os.ReadFile("forget"); err == nil && os.Remove("forget") == nil {
		clear(a.known)
		towa = string(b) == "towa"
	}
	// Like jcode: a new process knows only sessions it created or loaded.
	if !a.known[p.SessionId] {
		if towa {
			return acp.PromptResponse{}, &acp.RequestError{
				Code: -32002, Message: "Resource not found",
				Data: map[string]any{"sessionId": string(p.SessionId)},
			}
		}
		return acp.PromptResponse{}, &acp.RequestError{Code: -32602, Message: "Unknown ACP session id: " + string(p.SessionId)}
	}
	a.busy.Store(true)
	res, err := a.prompt(ctx, p)
	a.busy.Store(false)
	return res, err
}

// failFile reads a counter file the test agent uses to fail prompts: its
// first field is N, an optional second is "towa". It writes back N-1 and
// returns the N it read, 0 when the file is absent or spent.
func failFile(name string) (n int, towa bool) {
	b, err := os.ReadFile(name)
	if err != nil {
		return 0, false
	}
	var shape string
	// Sscan reports an error when the shape is missing: only n matters.
	_, _ = fmt.Sscan(string(b), &n, &shape)
	if n <= 0 {
		return 0, false
	}
	left := fmt.Sprint(n - 1)
	if shape != "" {
		left += " " + shape
	}
	_ = os.WriteFile(name, []byte(left), 0o600)
	return n, shape == "towa"
}

// towaStop is a prompt error as towa reports a provider failure: a typed
// stop in data, under -32603 whatever the kind (JOB-215).
func towaStop(kind, msg string) error {
	return &acp.RequestError{Code: -32603, Message: "Internal error", Data: map[string]any{
		"error": "turn stopped: " + kind + ": " + msg,
		"towa":  map[string]any{"stop": map[string]any{"kind": kind, "message": msg}},
	}}
}

func (a *agent) prompt(ctx context.Context, p acp.PromptRequest) (acp.PromptResponse, error) {
	// Record every prompt (one JSON string per line) for tests to inspect.
	var text string
	for _, b := range p.Prompt {
		if b.Text != nil {
			text += b.Text.Text
		}
	}
	if f, err := os.OpenFile("prompts", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
		line, _ := json.Marshal(text)
		_, _ = f.Write(append(line, '\n'))
		_ = f.Close()
	}
	if line := lastMessageLine(text); strings.Contains(text, "<messages>") && strings.HasPrefix(line, "phases ") {
		return a.phases(ctx, p, strings.TrimPrefix(line, "phases "))
	}
	if strings.Contains(text, "<messages>") {
		// Reply with a tool call and an echo, for session.subscribe. A
		// message saying "hold" keeps the turn open until cancelled.
		_ = a.conn.Load().SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.StartToolCall("t1", "Reading", acp.WithStartStatus(acp.ToolCallStatusInProgress))})
		_ = a.conn.Load().SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateToolCall("t1", acp.WithUpdateStatus(acp.ToolCallStatusCompleted))})
		if strings.Contains(text, "tool run") {
			// More tool calls in a row, for Desk's transcript spacing (JOB-134).
			for i := 2; i <= 4; i++ {
				id := acp.ToolCallId(fmt.Sprintf("t%d", i))
				_ = a.conn.Load().SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.StartToolCall(id, fmt.Sprintf("Step %d", i), acp.WithStartStatus(acp.ToolCallStatusInProgress), acp.WithStartRawInput(map[string]any{"command": fmt.Sprintf("echo step %d", i)}))})
				_ = a.conn.Load().SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateToolCall(id, acp.WithUpdateStatus(acp.ToolCallStatusCompleted))})
			}
		}
		_ = a.conn.Load().SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateAgentMessageText("echo: " + lastMessageLine(text))})
		if strings.Contains(text, "hidden journal tail") {
			for range 250 {
				_ = a.conn.Load().SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateAgentThoughtText("thinking")})
			}
		}
		if strings.Contains(text, "hold") {
			_ = os.WriteFile("held", nil, 0o600)
			<-a.cancel
			return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	// With a "crash" file present, die mid-turn like a crashing agent.
	if _, err := os.Stat("crash"); err == nil {
		os.Exit(3)
	}
	// A "busy" file holds a count of prompts to refuse as still processing,
	// like jcode after a prompt fails mid-stream.
	if b, err := os.ReadFile("busy"); err == nil {
		var n int
		if _, err := fmt.Sscan(string(b), &n); err == nil && n > 0 {
			_ = os.WriteFile("busy", fmt.Appendf(nil, "%d", n-1), 0o600)
			return acp.PromptResponse{}, &acp.RequestError{Code: -32000, Message: "Already processing a message"}
		}
	}
	// A "ratelimit" file holding N fails the next N prompts the way a
	// provider account limit does. "N towa" fails them with towa's typed
	// stop of kind overload, whose text has none of jcode's words (JOB-215).
	if n, towa := failFile("ratelimit"); n > 0 {
		if towa {
			return acp.PromptResponse{}, towaStop("overload", "provider overloaded")
		}
		return acp.PromptResponse{}, &acp.RequestError{Code: -32000, Message: "API Error: 429 rate_limit_error"}
	}
	// A "netfail" file holding N fails the next N prompts the way an
	// agent that cannot reach its provider does (JOB-66). "N towa" fails
	// them with towa's typed stop of kind network (JOB-215).
	if n, towa := failFile("netfail"); n > 0 {
		if towa {
			return acp.PromptResponse{}, towaStop("network", "send request")
		}
		return acp.PromptResponse{}, &acp.RequestError{Code: -32000, Message: "Failed to send request: error sending request for url (https://api.example/v1/messages): Connect"}
	}
	// With a "block" file present, hold the turn open until "go" appears.
	if _, err := os.Stat("block"); err == nil {
		_ = os.WriteFile("started", nil, 0o600)
		for {
			if _, err := os.Stat("go"); err == nil {
				break
			}
			select {
			case <-a.cancel:
				// Cancelled turns leave the ticket held, like a real agent.
				return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	// A "bgjob" file starts a background command and leaves it running
	// after the turn, as an agent running checks in the background does
	// (JOB-70). Its pid goes to "bgjob.pid".
	if _, err := os.Stat("bgjob"); err == nil {
		cmd := exec.Command("/bin/sh", "-c", "exec sleep 600")
		if cmd.Start() == nil {
			_ = os.WriteFile("bgjob.pid", []byte(strconv.Itoa(cmd.Process.Pid)), 0o600)
			go func() { _ = cmd.Wait() }()
		}
	}
	// A "noclose" file makes every turn end without touching the ticket,
	// like an agent whose tools all fail.
	if _, err := os.Stat("noclose"); err == nil {
		_ = a.conn.Load().SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateAgentMessageText("Waiting on the CI wake.")})
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	c, err := rpc.Dial(ctx, os.Getenv("JOBSHOP_SOCKET"))
	if err != nil {
		return acp.PromptResponse{}, err
	}
	defer func() { _ = c.Close() }()
	// The current ticket is the session's claim; close it as `jobshop close` would.
	ctx = telemetry.WithTraceParent(ctx, os.Getenv("JOBSHOP_TRACEPARENT"))
	if requestChanges(ctx, c, text) {
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	// A "park" file holds wait.add params: the turn parks its ticket with
	// them, as `jobshop wait add` does, once (JOB-120).
	if b, err := os.ReadFile("park"); err == nil && os.Remove("park") == nil {
		var wp rpc.WaitAddParams
		if err := json.Unmarshal(b, &wp); err != nil {
			return acp.PromptResponse{}, err
		}
		if err := c.Call(ctx, rpc.MethodWaitAdd, wp, nil); err != nil {
			return acp.PromptResponse{}, err
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	// A "release" file makes the turn hand its ticket back with a plain
	// release, once; a "defer" file does it as a timed deferral (JOB-189).
	if _, err := os.Stat("release"); err == nil && os.Remove("release") == nil {
		if err := c.Call(ctx, rpc.MethodRelease, rpc.ReleaseParams{Reason: "dropping it"}, nil); err != nil {
			return acp.PromptResponse{}, err
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	if _, err := os.Stat("defer"); err == nil && os.Remove("defer") == nil {
		until := time.Now().Add(time.Hour)
		if err := c.Call(ctx, rpc.MethodRelease, rpc.ReleaseParams{Reason: "window opens later", Until: &until, TimeWait: true}, nil); err != nil {
			return acp.PromptResponse{}, err
		}
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	// A "mint" file makes the turn ask for an identity token for acme/widget
	// first, as `jobshop gh` does, and close failed when the host cannot mint
	// one (JOB-194). A "failclose" file closes failed on its own account.
	if _, err := os.Stat("mint"); err == nil {
		var tok rpc.IdentityTokenResult
		if err := c.Call(ctx, rpc.MethodIdentityToken, rpc.IdentityParams{Target: "acme/widget"}, &tok); err != nil {
			_ = c.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{Resolution: "failed"}, nil)
			return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
		}
	}
	if _, err := os.Stat("failclose"); err == nil {
		_ = c.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{Resolution: "failed"}, nil)
		return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
	}
	// An "outcome" file holds the outcome word to close with (#385).
	var outcome string
	if b, err := os.ReadFile("outcome"); err == nil {
		outcome = strings.TrimSpace(string(b))
	}
	_ = c.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{Outcome: outcome}, nil)
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

// requestChanges closes a review ticket request_changes while the
// "request_changes" file holds a count above 0 (JOB-98). A review ticket
// is one whose title starts with "Review".
func requestChanges(ctx context.Context, c *rpc.Client, text string) bool {
	if !strings.Contains(text, "\n# Review ") {
		return false
	}
	b, err := os.ReadFile("request_changes")
	if err != nil {
		return false
	}
	var n int
	if _, err := fmt.Sscan(string(b), &n); err != nil || n <= 0 {
		return false
	}
	_ = os.WriteFile("request_changes", fmt.Appendf(nil, "%d", n-1), 0o600)
	_ = c.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{Resolution: domain.ResolutionRequestChanges, Comment: fmt.Sprintf("finding %d: handle the empty case", n)}, nil)
	return true
}

// phases walks a turn through thinking, a tool and a reply, advancing each
// time the file "<tag>.<n>" appears, so a browser test can look at every
// phase in order (JOB-192). A cancel ends the turn at once.
func (a *agent) phases(ctx context.Context, p acp.PromptRequest, tag string) (acp.PromptResponse, error) {
	conn := a.conn.Load()
	gate := func(n int) bool {
		for {
			if _, err := os.Stat(fmt.Sprintf("%s.%d", tag, n)); err == nil {
				return true
			}
			select {
			case <-a.cancel:
				return false
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	cancelled := acp.PromptResponse{StopReason: acp.StopReasonCancelled}
	_ = conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateAgentThoughtText("considering " + tag)})
	if !gate(1) {
		return cancelled, nil
	}
	_ = conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.StartToolCall("p1", "Phase tool "+tag, acp.WithStartStatus(acp.ToolCallStatusInProgress))})
	if !gate(2) {
		return cancelled, nil
	}
	_ = conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateToolCall("p1", acp.WithUpdateStatus(acp.ToolCallStatusCompleted))})
	_ = conn.SessionUpdate(ctx, acp.SessionNotification{SessionId: p.SessionId, Update: acp.UpdateAgentMessageText("answer " + tag)})
	if !gate(3) {
		return cancelled, nil
	}
	return acp.PromptResponse{StopReason: acp.StopReasonEndTurn}, nil
}

func (a *agent) Cancel(context.Context, acp.CancelNotification) error {
	select {
	case a.cancel <- struct{}{}:
	default:
	}
	return nil
}

func (a *agent) Authenticate(context.Context, acp.AuthenticateRequest) (acp.AuthenticateResponse, error) {
	return acp.AuthenticateResponse{}, nil
}

func (a *agent) Logout(context.Context, acp.LogoutRequest) (acp.LogoutResponse, error) {
	return acp.LogoutResponse{}, nil
}

func (a *agent) CloseSession(context.Context, acp.CloseSessionRequest) (acp.CloseSessionResponse, error) {
	return acp.CloseSessionResponse{}, nil
}

func (a *agent) ListSessions(context.Context, acp.ListSessionsRequest) (acp.ListSessionsResponse, error) {
	return acp.ListSessionsResponse{}, nil
}

func (a *agent) ResumeSession(context.Context, acp.ResumeSessionRequest) (acp.ResumeSessionResponse, error) {
	return acp.ResumeSessionResponse{}, nil
}

func (a *agent) SetSessionConfigOption(_ context.Context, p acp.SetSessionConfigOptionRequest) (acp.SetSessionConfigOptionResponse, error) {
	v := p.ValueId
	if v == nil {
		return acp.SetSessionConfigOptionResponse{}, &acp.RequestError{Code: -32602, Message: "want a value id"}
	}
	// Record each call and whether a prompt was running, one line each.
	line := fmt.Sprintf("%s=%s busy=%v\n", v.ConfigId, v.Value, a.busy.Load())
	if f, err := os.OpenFile("configsets", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
		_, _ = f.WriteString(line)
		_ = f.Close()
	}
	// Per session too: under load a second session can spawn and set
	// options before a test reads the first one's (JOB-45).
	if id := os.Getenv("JOBSHOP_SESSION"); id != "" {
		if f, err := os.OpenFile("configsets-"+id, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
			_, _ = f.WriteString(line)
			_ = f.Close()
		}
	}
	if a.busy.Load() {
		return acp.SetSessionConfigOptionResponse{}, &acp.RequestError{Code: -32000, Message: "busy; retry when it finishes"}
	}
	// A value listed in "configreject" is refused, like an unknown route.
	if b, err := os.ReadFile("configreject"); err == nil && strings.Contains(string(b), string(v.Value)) {
		return acp.SetSessionConfigOptionResponse{}, &acp.RequestError{Code: -32602, Message: "unknown model route " + string(v.Value)}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cur[string(v.ConfigId)] = string(v.Value)
	return acp.SetSessionConfigOptionResponse{ConfigOptions: a.configOptionsLocked()}, nil
}

func (a *agent) SetSessionMode(context.Context, acp.SetSessionModeRequest) (acp.SetSessionModeResponse, error) {
	return acp.SetSessionModeResponse{}, nil
}
