package scaleplan

import (
	"cmp"
	"maps"
	"time"
)

type crashLoop struct {
	recent []time.Time
	pause  Pause
}

// Pause is a temporary crash-loop quarantine.
type Pause struct {
	Until time.Time
	Why   string
}

// Health is a detached snapshot for status, attention and trigger scans.
type Health struct {
	Quarantined map[string]string
	Paused      map[string]Pause
}

// Health snapshots quarantined pools and active crash pauses.
func (s *Scheduler) Health(now time.Time) Health {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := Health{Quarantined: make(map[string]string, len(s.quarantined)), Paused: map[string]Pause{}}
	maps.Copy(h.Quarantined, s.quarantined)
	for pool, c := range s.crashes {
		if now.Before(c.pause.Until) {
			h.Paused[pool] = c.pause
		}
	}
	return h
}

// Paused reports whether a temporary or permanent quarantine blocks starts.
func (s *Scheduler) Paused(pool string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, permanent := s.quarantined[pool]
	return permanent || now.Before(s.crashes[pool].pause.Until)
}

// RecordCrash starts a pause immediately at the crash limit. The controller
// can then run preflight without holding up the scheduler.
func (s *Scheduler) RecordCrash(pool string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.crashes == nil {
		s.crashes = map[string]crashLoop{}
	}
	c := s.crashes[pool]
	recent, pause := PoolCrash(c.recent, now)
	c.recent = recent
	if pause {
		c.pause.Until = now.Add(PoolPause)
		c.pause.Why = cmp.Or(c.pause.Why, "sessions crash-looping")
	}
	s.crashes[pool] = c
	return pause
}

// SetPauseReason attaches the failed session and preflight diagnostics.
func (s *Scheduler) SetPauseReason(pool, why string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.crashes[pool]
	if !c.pause.Until.IsZero() {
		c.pause.Why = why
		s.crashes[pool] = c
	}
	return c.pause.Until
}

// Quarantine records a permanent spawn failure and reports whether the
// pool was already quarantined.
func (s *Scheduler) Quarantine(pool, reason string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.quarantined == nil {
		s.quarantined = map[string]string{}
	}
	_, already := s.quarantined[pool]
	s.quarantined[pool] = reason
	return already
}

// Unquarantine also resets the pool's crash window, even if a temporary
// pause was its only quarantine.
func (s *Scheduler) Unquarantine(pool string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.quarantined, pool)
	delete(s.crashes, pool)
}

// ClearExcept lifts permanent quarantines after reload except for failed
// preflights. Unlike an explicit unquarantine, it retains crash history.
func (s *Scheduler) ClearExcept(failed map[string]string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cleared []string
	for pool := range s.quarantined {
		if _, keep := failed[pool]; keep {
			continue
		}
		delete(s.quarantined, pool)
		if c, ok := s.crashes[pool]; ok {
			c.pause = Pause{}
			s.crashes[pool] = c
		}
		cleared = append(cleared, pool)
	}
	return cleared
}
