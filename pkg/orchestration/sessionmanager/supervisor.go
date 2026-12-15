package sessionmanager

import (
	"fmt"
	"maps"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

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
