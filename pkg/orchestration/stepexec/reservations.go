package stepexec

import (
	"sync"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Reservations tracks attempts the controller is running, by step ticket id,
// and how many run per workflow step.
type Reservations struct {
	mu      sync.Mutex
	running map[string]bool
	per     map[string]int // workflow/step -> running attempts
}

// Active reports whether a ticket already has a running attempt.
func (a *Reservations) Active(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.running[id]
}

// Reserve claims capacity and returns its release function, or nil if full.
func (a *Reservations) Reserve(t domain.Ticket, s config.Step) func() {
	key := t.Project + "/" + s.ID + "/" + s.Type
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running[t.ID] || a.per[key] >= s.ConcurrencyLimit() {
		return nil
	}
	if a.running == nil {
		a.running = map[string]bool{}
		a.per = map[string]int{}
	}
	a.running[t.ID] = true
	a.per[key]++
	return func() { a.mu.Lock(); defer a.mu.Unlock(); delete(a.running, t.ID); a.per[key]-- }
}
