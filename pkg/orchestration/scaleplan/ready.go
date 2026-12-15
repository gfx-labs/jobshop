package scaleplan

// ReadyChan is the channel the next wake of pool closes.
func (s *Scheduler) ReadyChan(pool string) <-chan struct{} {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	ch, ok := s.readyWakes[pool]
	if !ok {
		if s.readyWakes == nil {
			s.readyWakes = map[string]chan struct{}{}
		}
		ch = make(chan struct{})
		s.readyWakes[pool] = ch
	}
	return ch
}

// WakePool ends the idle wait of every runner of pool.
func (s *Scheduler) WakePool(pool string) {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	if ch := s.readyWakes[pool]; ch != nil {
		close(ch)
		delete(s.readyWakes, pool)
	}
}

// WakeAllPools wakes every pool. A close can unblock a ticket of another
// pool, and a reload can change resource caps, so those wake them all.
func (s *Scheduler) WakeAllPools() {
	s.readyMu.Lock()
	defer s.readyMu.Unlock()
	for pool, ch := range s.readyWakes {
		close(ch)
		delete(s.readyWakes, pool)
	}
}
