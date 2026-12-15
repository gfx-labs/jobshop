package session

import (
	"errors"
	"io/fs"
	"log/slog"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
)

// Placement is where a new session host starts.
type Placement = sandbox.HostPlacement

// StartDetached starts the session host for dir as this binary re-exec'd
// in its own session (acphost.StartDetached, #904), with env as its
// environment. It returns once the agent started; a setup failure is a
// *host.SpawnError, and host.Permanent sees through it.
//
// The host goes in the sessions slice or cgroup, so its load counts
// against the sessions cap and not the controller's share (JOB-91), and
// with systemd outside the controller's unit (#992). A placement that
// cannot be used leaves the host in the controller's cgroup, as before,
// and logs it.
func StartDetached(id, dir string, env []string, p Placement, log *slog.Logger) (*proc.Detached, error) {
	switch {
	case p.Systemd:
		d, err := host.StartDetached(dir, env, host.InScope(p.Slice))
		var se *host.SpawnError
		if err == nil || errors.As(err, &se) {
			// A SpawnError is the agent's setup, not the scope: a start
			// without the scope would fail the same way.
			return d, err
		}
		// The scope could not be started (no manager, or this process is
		// outside its manager's tree).
		log.Warn("session host stays in the controller cgroup", "session", id, "slice", p.Slice, "err", err)
	case p.Cgroup != "":
		d, err := host.StartDetached(dir, env, host.InCgroup(p.Cgroup))
		var pe *fs.PathError
		if err == nil || !errors.As(err, &pe) || pe.Path != p.Cgroup {
			return d, err
		}
		// InCgroup fails the start when the cgroup cannot be opened.
		log.Warn("session host stays in the controller cgroup", "session", id, "err", err)
	}
	return host.StartDetached(dir, env)
}
