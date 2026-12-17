// Package controltest starts a controller for tests that drive it through
// its RPC API (JOB-47), as a user, Desk or a session would. A test outside
// pkg/orchestration/control imports it instead of reaching into controller internals.
//
// The controller runs on a temp root with a fake clock, an hourly ticker
// that never fires on its own, supervisor passes on request (Pass) and
// session hosts in-process (InProcHosts). Sessions whose agent is not in
// the config are external: nothing spawns for them, and a test writes
// their journal files itself.
package controltest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gfx-labs/acphost/pkg/proc"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Epoch is the fake clock's start time.
var Epoch = time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

// DialWait bounds how long Dial, PassUntil and PassEventually wait. It only
// matters on failure.
const DialWait = 30 * time.Second

// RealHosts in control.Options.Hosts asks Start to run detached host
// processes (control.Run's default) instead of in-process hosts, and to
// stop any leftover host processes when the test ends.
var RealHosts control.HostRunner = realHosts{}

type realHosts struct{}

func (realHosts) Start(string) error { return errors.New("controltest.RealHosts is a marker") }
func (realHosts) Stop(string) bool   { return false }

const (
	clockStep   = 50 * time.Millisecond
	clockBudget = 30 * time.Second
)

// NewRoot makes a temp controller root and writes cfg as its config,
// with every $ROOT replaced by the root dir (for pool dirs). The dir is
// short (ShortDir, not t.TempDir) because unix socket paths under it
// are limited to 108 bytes.
func NewRoot(t testing.TB, cfg string) config.Root {
	t.Helper()
	root := config.Root{Dir: ShortDir(t)}
	WriteConfig(t, root, cfg)
	return root
}

// WriteConfig replaces root's config, expanding $ROOT to root.Dir. A
// running controller sees it on its next reload.
func WriteConfig(t testing.TB, root config.Root, cfg string) {
	t.Helper()
	expanded := strings.ReplaceAll(cfg, "$ROOT", root.Dir)
	if err := os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(expanded), 0o600); err != nil {
		t.Fatal(err)
	}
}

// Controller is one running controller and its admin client.
type Controller struct {
	Root  config.Root
	Admin *rpc.Client
	// Clock is the fake clock, nil when Options.Clock was set to another.
	Clock *clock.Fake
	// Hosts is the host runner used by this controller (nil for detached hosts).
	Hosts control.HostRunner

	t         testing.TB
	opt       control.Options
	realHosts bool
	pass      chan chan struct{}
	cancel    context.CancelFunc
	done      chan error
	once      sync.Once
	metrics   chan string
	murl      string
}

// Start runs a controller on root until the test ends or Stop. opt's zero
// fields get the test defaults: a fake clock at Epoch, Tick of an hour,
// in-process hosts, t.Output() logging and the test binary as HostExe.
// Pass Hosts: RealHosts to use real detached host processes. Starting
// again on the same root after Stop (or calling Restart) is a controller
// restart.
func Start(t testing.TB, root config.Root, opt control.Options) *Controller {
	t.Helper()
	return startController(t, root, opt, true)
}

func startController(t testing.TB, root config.Root, opt control.Options, registerHostCleanup bool) *Controller {
	t.Helper()
	c := &Controller{
		Root:    root,
		t:       t,
		pass:    make(chan chan struct{}),
		done:    make(chan error, 1),
		metrics: make(chan string, 1),
	}
	if opt.Clock == nil {
		c.Clock = clock.NewFake(Epoch)
		opt.Clock = c.Clock
	} else if f, ok := opt.Clock.(*clock.Fake); ok {
		c.Clock = f
	}
	if opt.Tick == 0 {
		opt.Tick = time.Hour
	}
	if opt.Log == nil {
		opt.Log = slog.New(slog.NewTextHandler(t.Output(), nil))
	}
	switch opt.Hosts.(type) {
	case realHosts:
		c.realHosts = true
		opt.Hosts = nil
		if registerHostCleanup {
			t.Cleanup(func() { stopDetachedHosts(t, root) })
		}
	case nil:
		h := NewInProcHosts()
		opt.Hosts = h
		if registerHostCleanup {
			t.Cleanup(h.StopAll)
		}
	}
	c.Hosts = opt.Hosts
	if opt.HostExe == "" {
		opt.HostExe = os.Args[0]
	}
	// Preserve resolved options for Restart (before binding per-run channels).
	c.opt = opt
	if c.realHosts {
		c.opt.Hosts = RealHosts
	}
	opt.Pass = c.pass
	if opt.MetricsReady == nil {
		opt.MetricsReady = func(addr string) { c.metrics <- addr }
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	go func() { c.done <- control.Run(ctx, root, opt) }()
	t.Cleanup(c.Stop)
	c.Admin = c.Dial(root.AdminSocket())
	return c
}

// Restart stops this controller (leaving session hosts running) and starts
// a new one on the same root with the same clock, hosts and options.
func (c *Controller) Restart() *Controller {
	c.t.Helper()
	c.Stop()
	return startController(c.t, c.Root, c.opt, false)
}

// Option adjusts the controller options before StartWith starts it.
type Option func(*control.Options)

// WithVersion sets the version and commit the version method reports.
func WithVersion(version, commit string) Option {
	return func(o *control.Options) { o.Version, o.Commit = version, commit }
}

// WithClock sets the controller's clock.
func WithClock(clk clock.Clock) Option {
	return func(o *control.Options) { o.Clock = clk }
}

// WithLogger sets the controller's logger.
func WithLogger(log *slog.Logger) Option {
	return func(o *control.Options) { o.Log = log }
}

// WithRealHosts runs detached host processes instead of in-process hosts.
func WithRealHosts() Option {
	return func(o *control.Options) { o.Hosts = RealHosts }
}

// WithHostExe sets the binary used to launch detached hosts and command steps.
func WithHostExe(exe string) Option {
	return func(o *control.Options) { o.HostExe = exe }
}

// StartWith is Start for a test outside pkg/orchestration/control that needs only the
// default controller or a few options: it names no control type, so an
// adapter's tests do not import the controller (JOB-174).
func StartWith(t testing.TB, root config.Root, opts ...Option) *Controller {
	t.Helper()
	var o control.Options
	for _, f := range opts {
		f(&o)
	}
	return Start(t, root, o)
}

// MetricsURL is the /metrics URL. The config must set
// telemetry.metrics_listen (127.0.0.1:0 picks a free port).
func (c *Controller) MetricsURL() string {
	c.t.Helper()
	if c.murl == "" {
		select {
		case addr := <-c.metrics:
			c.murl = "http://" + addr + "/metrics"
		case <-time.After(DialWait):
			c.t.Fatal("no metrics listener: set telemetry.metrics_listen")
		}
	}
	return c.murl
}

// Stop stops the controller and waits for it. Sessions' hosts keep
// running, as on a real controller restart.
func (c *Controller) Stop() {
	c.once.Do(func() {
		c.cancel()
		if err := <-c.done; err != nil && !errors.Is(err, context.Canceled) {
			c.t.Errorf("controller: %v", err)
		}
	})
}

// Dial connects to a controller socket (the admin socket, or a session's
// cli.sock from session.new), retrying until it listens.
func (c *Controller) Dial(path string) *rpc.Client {
	c.t.Helper()
	deadline := time.Now().Add(DialWait)
	for {
		cl, err := rpc.Dial(context.Background(), path)
		if err == nil {
			c.t.Cleanup(func() { _ = cl.Close() })
			return cl
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("dial %s: %v", path, err)
		}
		<-time.After(10 * time.Millisecond)
	}
}

// Call is Admin.Call that fails the test on an error.
func (c *Controller) Call(method string, params, out any) {
	c.t.Helper()
	if err := c.Admin.Call(context.Background(), method, params, out); err != nil {
		c.t.Fatalf("%s: %v", method, err)
	}
}

// StartPass requests one supervisor pass and returns a channel closed when
// it finishes. Use Pass when the caller does not need to act mid-pass.
func (c *Controller) StartPass() <-chan struct{} {
	c.t.Helper()
	done := make(chan struct{})
	select {
	case c.pass <- done:
	case <-time.After(DialWait):
		c.t.Fatal("controller took no pass")
	}
	return done
}

// Pass runs n whole supervisor passes and returns when they are done.
// Use it instead of sleeping through ticks before a negative assertion.
func (c *Controller) Pass(n int) {
	c.t.Helper()
	for range n {
		done := c.StartPass()
		select {
		case <-done:
		case <-time.After(DialWait):
			c.t.Fatal("pass did not finish")
		}
	}
}

// PassUntil runs passes until cond holds without advancing c.Clock. Work
// that runs outside the pass (host events, auto steps) may need several,
// so it waits on the condition, not a pass count.
func (c *Controller) PassUntil(cond func() bool, msg string) {
	c.t.Helper()
	deadline := time.Now().Add(DialWait)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatal(msg)
		}
		c.Pass(1)
		<-time.After(10 * time.Millisecond)
	}
}

// PassEventually runs supervisor passes until cond holds, stepping c.Clock
// by 50ms per attempt (up to 30s of fake time) so fake-clock backoffs,
// restart delays and polls advance without wall-time waits.
func (c *Controller) PassEventually(cond func() bool, msg string) {
	c.t.Helper()
	budget := clockBudget
	deadline := time.Now().Add(DialWait)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatal(msg)
		}
		c.Pass(1)
		if c.Clock != nil && budget > 0 {
			c.Clock.Advance(clockStep)
			budget -= clockStep
			settleClock(c.Clock)
		} else {
			<-time.After(10 * time.Millisecond)
		}
	}
}

// settleClock gives the controller a moment to arm its next timer after
// the fake clock moved: returns when a timer is added, or after a short
// real wait when none comes.
func settleClock(clk *clock.Fake) {
	done := make(chan struct{})
	stop := time.AfterFunc(5*time.Millisecond, func() { close(done) })
	defer stop.Stop()
	clk.WaitFor(clk.Waiters()+1, done)
}

func stopDetachedHosts(t testing.TB, root config.Root) {
	selfPid := os.Getpid()
	entries, _ := os.ReadDir(root.SessionDir(""))
	var pids []int
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(root.SessionDir(e.Name()), proc.SupervisorPidFile))
		if err != nil {
			continue
		}
		var p int
		if _, err := fmt.Sscan(string(b), &p); err == nil && p > 1 && p != selfPid {
			if syscall.Kill(p, syscall.SIGTERM) == nil {
				pids = append(pids, p)
			}
		}
	}
	if len(pids) == 0 {
		return
	}
	deadline := time.Now().Add(DialWait)
	for {
		alive := false
		for _, p := range pids {
			b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p))
			if err == nil && !strings.Contains(string(b), ") Z ") {
				alive = true
				break
			}
		}
		if !alive {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("detached hosts did not exit: %v", pids)
			return
		}
		<-time.After(20 * time.Millisecond)
	}
}
