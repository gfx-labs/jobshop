// Package configwatch serializes config reloads, watches their inputs and
// tracks load failures. The controller applies each config and owns all writes.
package configwatch

import (
	"sync"
	"time"
)

// State belongs to one controller. Its zero value is ready to use.
type State struct {
	reloadMu sync.Mutex

	// Attention can read health during a reload, even from the reload itself.
	mu      sync.Mutex
	health  Health
	swapped chan struct{}
}

// Health reports startup fallback (#227) and failed watch reloads (#533).
type Health struct {
	ConfigErr, WatchErr     string
	ConfigErrAt, WatchErrAt time.Time
}

// Health returns the latest startup and watcher errors together.
func (s *State) Health() Health {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.health
}

// ServingLastGood records the pack error the controller started past.
func (s *State) ServingLastGood(err error, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health.ConfigErr, s.health.ConfigErrAt = err.Error(), at
}

// Reload serializes the read and all its effects so the last file read wins.
// Manual failures leave any prior watch failure in place.
func (s *State) Reload(by string, now func() time.Time, apply func() error) (err error) {
	defer func() {
		if err == nil {
			s.notify()
		}
	}()
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	err = apply()
	if err != nil && by == "watch" {
		message, at := err.Error(), now()
		s.mu.Lock()
		s.health.WatchErr, s.health.WatchErrAt = message, at
		s.mu.Unlock()
	}
	return err
}

// Accepted clears both failures before the controller publishes the change.
func (s *State) Accepted() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.health.ConfigErr, s.health.WatchErr = "", ""
}

func (s *State) notify() {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Only one resync is needed per burst. The channel is nil before Watch.
	select {
	case s.swapped <- struct{}{}:
	default:
	}
}
