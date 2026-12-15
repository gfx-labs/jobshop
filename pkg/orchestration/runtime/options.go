package runtime

import (
	"log/slog"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

// DefaultLease is the claim lease when the config sets none.
const DefaultLease = 30 * time.Minute

// HostRunner runs session hosts for Options.Hosts. Start begins a host
// for a session directory whose spec is written; it must not wait for the
// host to listen. Stop stops the host for dir and waits for it, reporting
// false for a dir it does not run so the controller signals the pid in
// the dir as usual.
type HostRunner interface {
	Start(dir string) error
	Stop(dir string) bool
}

// Options tune a controller. Zero values use defaults.
type Options struct {
	Tick time.Duration // lease sweep interval, default 30s
	// Clock is the time source for every controller timer and timestamp.
	// Default the wall clock; tests pass a clock.Fake (#362).
	Clock clock.Clock
	Log   *slog.Logger
	// HostExe is the jobshop binary sessions and command steps see: first
	// on their PATH, JOBSHOP_BIN, bound into sandboxes, and left out of
	// background jobs. Default /proc/self/exe. Session hosts always run
	// this binary (acphost.StartDetached re-execs it, #904).
	HostExe string
	// Hosts, if set, starts and stops session hosts instead of a detached
	// process per session. Tests run hosts in-process with it so a test of
	// controller logic does not pay a process spawn per host (#361).
	Hosts HostRunner
	// Preflight checks an isolated pool's host prerequisites at start and
	// reload (#728). Default acphost.Preflight; tests set a fake.
	Preflight func(host.Spec, ...host.PreflightOption) (host.PreflightReport, error)
	// Backoff is the first wait after a provider rate limit, doubling to
	// 15x. Default 1m; tests shorten it.
	Backoff time.Duration
	// OutageProbe is how often a host outage (an identity that cannot get
	// credentials, JOB-194) is probed for recovery. Default 1m; tests
	// shorten it.
	OutageProbe time.Duration
	// RestartDelay is the pause before restarting an interrupted session.
	// Default 2s.
	RestartDelay time.Duration
	// MessagePoll is how often a running turn checks for interrupt
	// messages. Default 2s.
	MessagePoll time.Duration
	// Poll is the fallback for a missed wake: an idle session looks for
	// ready work this often. A ticket that becomes ready wakes the pool's
	// idle sessions at once (JOB-197), so this only covers what sends no
	// wake, like a deferral running out. Default 30s.
	Poll time.Duration
	// MetricsReady, if set, receives the /metrics listen address once it
	// is bound (tests use ":0" in the config).
	MetricsReady func(addr string)
	// Tracer makes the controller's spans. The serve command passes the
	// process tracer from telemetry.Start, with Log from the same call.
	// Default: spans with no exporter, so trace context still propagates.
	Tracer trace.Tracer
	// Resource is the process resource from telemetry.Start; /metrics
	// serves it as target_info (JOB-106). Nil: service.name=jobshop only.
	Resource *resource.Resource
	// Reload, if set, triggers a config reload per receive. The serve
	// command sends on SIGHUP; tests send directly.
	Reload <-chan struct{}
	// Pass, if set, runs one supervisor pass per receive and closes the
	// received channel when it is done. Tests use it instead of sleeping
	// through ticks (#359).
	Pass <-chan chan struct{}
	// SlowTick is how long a pass must take to log a "slow tick" record
	// with its evidence (JOB-212). Default 1s; tests shorten it.
	SlowTick time.Duration
	// EventBuffer is the per-subscriber events.subscribe buffer. Default
	// DefaultEventBuffer; tests shrink it to force lagged.
	EventBuffer int
	// Version and Commit identify the running binary for the version
	// method (#180).
	Version, Commit string
	// ShellProbe lists the commands an agent's tool shell must find on
	// its PATH before a host is spawned (JOB-67); a miss quarantines the
	// pool. The serve command passes session.DefaultShellProbe; nil skips it, as
	// test hosts are not named jobshop.
	ShellProbe []string
}

func (opt *Options) defaults() {
	defaultInterval := func(d *time.Duration, fallback time.Duration) {
		if *d <= 0 {
			*d = fallback
		}
	}
	defaultInterval(&opt.Tick, 30*time.Second)
	defaultInterval(&opt.Backoff, time.Minute)
	defaultInterval(&opt.OutageProbe, time.Minute)
	defaultInterval(&opt.RestartDelay, 2*time.Second)
	defaultInterval(&opt.MessagePoll, 2*time.Second)
	defaultInterval(&opt.Poll, 30*time.Second)
	if opt.Log == nil {
		// Libraries never log to the process default (JOB-49).
		opt.Log = slog.New(slog.DiscardHandler)
	}
	if opt.Clock == nil {
		opt.Clock = clock.Real{}
	}
}
