package control

import (
	"context"
	"maps"
	"sync"
	"sync/atomic"
)

// supervisor owns session registration independently of pool scheduling.
type supervisor struct {
	mu       sync.Mutex
	sessions map[string]context.CancelFunc // open session id -> stops its cli.sock
	runners  map[string]*runner
	// readOnly are sessions limited to read methods until a human
	// writes (#606); mirrors SessionFields.ReadOnly.
	readOnly map[string]bool
	// watchers counts Desk streams per session: a watched question chat
	// stays open (JOB-52).
	watchers map[string]int
	drain    atomic.Bool // full shutdown in progress: start nothing new
}

func newSupervisor() supervisor {
	return supervisor{sessions: map[string]context.CancelFunc{}, runners: map[string]*runner{}, readOnly: map[string]bool{}, watchers: map[string]int{}}
}

func (c *supervisor) lookup(id string) *runner {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runners[id]
}

// setReadOnly records a session's read-only state for the socket gate.
func (c *supervisor) setReadOnly(id string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if on {
		c.readOnly[id] = true
	} else {
		delete(c.readOnly, id)
	}
}

func (c *supervisor) isReadOnly(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readOnly[id]
}

// watch counts a Desk client streaming session id; the returned func
// ends it.
func (c *supervisor) watch(id string) func() {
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

func (c *supervisor) watched(id string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.watchers[id] > 0
}

// Snapshot the drivers before checking backoffs or heartbeating claims.
func (c *supervisor) liveRunners() map[string]*runner {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.runners)
}
