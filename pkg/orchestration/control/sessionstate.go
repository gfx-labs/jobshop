package control

import (
	"time"

	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
)

// slowScan is the scan length that gets a log line: the slow tick
// threshold.
func (c *Controller) slowScan() time.Duration {
	if c.probe != nil {
		return c.probe.Threshold
	}
	return tickprobe.DefaultThreshold
}

func (c *Controller) probeSessionHost(dir string) bool {
	if c.hostAlive != nil {
		return c.hostAlive(dir)
	}
	return session.HostAlive(dir)
}
