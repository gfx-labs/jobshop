package sessionmanager

import (
	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/execution/session"
)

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
