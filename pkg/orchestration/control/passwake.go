package control

// wakePass asks the serve loop for a supervisor pass now, not at the next
// tick (JOB-193). The channel holds one wake, so wakes that arrive before
// the loop takes one, or while a pass runs, cost one further pass in all.
// A controller built by hand in a test has no channel.
func (c *Controller) wakePass() { notify(c.offWake) }

// A pending notification already schedules a pass. A nil channel disables it.
func notify(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
