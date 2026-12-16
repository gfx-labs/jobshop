// Package sessionmanager runs session drivers inside the controller process.
// It owns session ticket mutations, host lifetimes and turn delivery. The
// controller supplies authorization, CLI sockets and pool/workflow policy.
package sessionmanager

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"sync"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/proc"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Options contains only the process and turn settings consumed by drivers.
type Options struct {
	HostExe string
	Hosts   interface {
		Start(dir string) error
		Stop(dir string) bool
	}
	ShellProbe                               []string
	Poll, MessagePoll, Backoff, RestartDelay time.Duration
}

// Manager binds one controller's services to its persistent Supervisor.
// Config and lease duration stay live across reloads. Go joins each driver
// to the controller's shutdown wait group.
type Manager struct {
	Super    *Supervisor
	Store    store.Store
	Root     config.Root
	Context  context.Context
	Go       func(func())
	Config   func() *config.Config
	LeaseDur func() time.Duration
	Options  Options
	Clock    clock.Clock
	Log      *slog.Logger
	Tracer   trace.Tracer
	Metrics  *telemetry.Metrics

	// Process resources shared with command steps and the CLI listeners.
	GitMu          *sync.Mutex
	Cgroups        *sandbox.Cgroups
	DNS            *sandbox.DNSChecks
	IsolationKey   func(pool string) []string
	ApplyIsolation func(*host.Spec, string) error
	RunRuleCommand func(context.Context, string, string, io.Reader, io.Writer, io.Writer) error
	HostAlive      func(string) bool
	SocketPath     func(string) string
	OpenSession    func(domain.Ticket) error
	CloseSession   func(string)

	// Runners observe scheduling and outage decisions, never change them.
	Scheduler interface {
		ReadyChan(string) <-chan struct{}
		Drained(string) bool
		View(string) scaleplan.View
	}
	Outages interface {
		Paused(string) bool
		Hold(domain.Ticket) (string, bool)
	}
	KeepWarm       func(context.Context, string) bool
	SlotEnv        func(context.Context, domain.Ticket) []string
	QuarantinePool func(context.Context, string, string)
	PoolCrashed    func(string, string)
	CrashRelease   func(context.Context, string)

	// Notify the owning controller services after ticket and turn changes.
	CountClose             func(context.Context, domain.Ticket)
	StepEvent              func(context.Context, *config.Config, domain.Ticket)
	StepEvents             func(context.Context, *config.Config, []string)
	ScaleEvent             func(context.Context, string, string, string, int)
	Publish                func([]rpc.Event)
	RecordCgroupMetrics    func(context.Context, *config.Config, map[string][]string)
	RecordInboxGauges      func(context.Context, *config.Config)
	AnswerDelivered        func(context.Context, []domain.Ticket)
	RecordAttentionSummary func(context.Context, string, string)
}

// Supervisor owns session registration independently of pool scheduling.
type Supervisor struct {
	slotMu  sync.Mutex // choosing a per-session id and creating its ticket are one step
	scan    sessionrun.ScanState
	mu      sync.Mutex
	runners map[string]*runner
	// readOnly are sessions limited to read methods until a human
	// writes (#606); mirrors SessionFields.ReadOnly.
	readOnly map[string]bool
	// watchers counts Desk streams per session: a watched question chat
	// stays open (JOB-52).
	watchers map[string]int
}

// NewSupervisor creates a registry shared by the controller and all its runners.
func NewSupervisor() *Supervisor {
	return &Supervisor{runners: map[string]*runner{}, readOnly: map[string]bool{}, watchers: map[string]int{}}
}

func (c *Supervisor) lookup(id string) *runner {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runners[id]
}

// SetReadOnly records a session's read-only state for the socket gate.
func (c *Supervisor) SetReadOnly(id string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if on {
		c.readOnly[id] = true
	} else {
		delete(c.readOnly, id)
	}
}

// IsReadOnly reports whether the socket and ACP tool gates restrict this session.
func (c *Supervisor) IsReadOnly(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readOnly[id]
}

// Watch counts a Desk client streaming session id; the returned func
// ends it.
func (c *Supervisor) Watch(id string) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.watchers[id]++
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.watchers[id]--; c.watchers[id] <= 0 {
			delete(c.watchers, id)
		}
	}
}

// Watched reports whether a Desk stream keeps the session open.
func (c *Supervisor) Watched(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watchers[id] > 0
}

// Snapshot the drivers before checking backoffs or heartbeating claims.
func (c *Supervisor) liveRunners() map[string]*runner {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.runners)
}

// WakeRunner ends a runner's idle wait so it sees a cordon change, or a
// new message (#603), now instead of at its next poll.
func (c *Supervisor) WakeRunner(id string) {
	if r := c.lookup(id); r != nil {
		notify(r.restartWake)
	}
}

// A pending notification already schedules a pass. A nil channel disables it.
func notify(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (c *Supervisor) requireRunner(id string) (*runner, error) {
	r := c.lookup(id)
	if r == nil {
		return nil, fmt.Errorf("%w: session %s has no controller-driven host", domain.ErrInvalid, id)
	}
	return r, nil
}

// Pool identifies which queue to wake for a direct message or assignment.
func (c *Supervisor) Pool(id string) (string, bool) {
	r := c.lookup(id)
	if r == nil {
		return "", false
	}
	return r.pool, true
}

// Busy reports an active turn, including any unclosed-ticket reminder.
func (c *Supervisor) Busy(id string) bool {
	r := c.lookup(id)
	return r != nil && r.turning.Load()
}

// RestartRequest checks the runner before the controller logs and requests a restart.
func (c *Supervisor) RestartRequest(id string) (func(bool), error) {
	r, err := c.requireRunner(id)
	if err != nil {
		return nil, err
	}
	return r.requestRestart, nil
}

// Cancel interrupts only the current turn and reports whether one was running.
func (c *Supervisor) Cancel(id string) (bool, error) {
	r, err := c.requireRunner(id)
	if err != nil {
		return false, err
	}
	if !r.inTurn.Load() {
		return false, nil
	}
	notify(r.cancelNow)
	return true, nil
}

// FillInfo snapshots the runner without exposing its locks or channels.
func (c *Supervisor) FillInfo(id string, info *rpc.SessionInfo) {
	r := c.lookup(id)
	if r != nil {
		r.mu.Lock()
		info.AgentPid = r.agentPid
		if !r.backoffUntil.IsZero() {
			bu := r.backoffUntil
			info.BackoffUntil = &bu
		}
		r.mu.Unlock()
		info.Crashes = r.crashCount()
		if r.inTurn.Load() || r.turning.Load() {
			// turning also covers the unclosed reminder, a turn inTurn
			// does not (JOB-184): the timeline reads the same flag.
			info.Busy = true
			t := r.traffic.Running()
			info.Tool, info.ToolTarget, info.ToolIntent = t.Title, t.Target, t.Intent
		}
		info.Drained = r.c.Scheduler.Drained(r.pool)
	}
}

// ReapOrphans stops hosts whose session is not open: leftovers from a crash
// between spawn and record, or from a session closed while the controller
// was down.
func (c *Manager) ReapOrphans(ctx context.Context, open []domain.Ticket) {
	for _, id := range c.SessionScanner().Orphans(ctx, open) {
		c.Log.WarnContext(ctx, "stopping orphaned host", "session", id)
		c.StopHost(c.Root.SessionDir(id))
	}
}

// StopAll is the full shutdown: end every session, then stop.
func (c *Manager) StopAll() {
	ctx := context.WithoutCancel(c.Context)
	cfg := c.Config()
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		c.Log.Error("shutdown: list sessions", "err", err)
	}
	var wg sync.WaitGroup
	for _, t := range open {
		wg.Go(func() {
			c.StopRunner(t.ID)
			if t2, err := store.Close(ctx, c.Store, "controller", t.ID, nil, "shutdown"); err != nil {
				c.Log.Error("shutdown: close session", "session", t.ID, "err", err)
			} else {
				c.CountClose(ctx, t2)
			}
			c.EndSession(ctx, cfg, t.ID, "controller shutdown")
		})
	}
	wg.Wait()
	c.Log.Info("all sessions stopped", "count", len(open))
}

// EndSession stops a session's socket, frees everything it held and removes
// its worktree.
func (c *Manager) EndSession(ctx context.Context, cfg *config.Config, id, reason string) {
	c.CloseSession(id)
	c.Super.SetReadOnly(id, false)
	// Every caller stopped the host first, so exit.json is written.
	c.saveEnded(ctx, id)
	if t, err := c.Store.Get(ctx, id); err == nil {
		c.RemoveWorktree(cfg, t, "endSession: "+reason)
		c.RemoveSlotHome(cfg, t)
	}
	released, err := c.Store.Expire(ctx, "controller", id, reason)
	if err != nil {
		c.Log.ErrorContext(ctx, "release session claims", "session", id, "err", err)
		return
	}
	c.StepEvents(ctx, cfg, released)
	if len(released) > 0 {
		c.Log.InfoContext(ctx, "released session claims", "session", id, "tickets", released)
	}
}

// StopHost asks a host to stop (it forwards SIGTERM to the agent's group),
// waits for it on its lock, and kills it if it is still running after
// session.HostStopWait. Then it stops what is left of the session's
// processes. In-process hosts (Options.Hosts, tests) stop through their
// runner.
func (c *Manager) StopHost(dir string) {
	if c.Options.Hosts != nil && c.Options.Hosts.Stop(dir) {
		return
	}
	if session.StopDetached(dir, session.HostStopWait) {
		session.StopProcs(dir)
	}
}

// StartDetachedHost starts the session host for dir where the config
// places it (JOB-91, #992), see session.StartDetached.
func (c *Manager) StartDetachedHost(id, dir string) (*proc.Detached, error) {
	return session.StartDetached(id, dir, session.InheritedEnv(), c.Cgroups.HostPlacement(c.Config().Limits), c.Log)
}
