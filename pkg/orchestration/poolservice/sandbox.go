package poolservice

import (
	"context"
	"fmt"

	"github.com/gfx-labs/acphost/pkg/sandbox"

	"github.com/gfx-labs/jobshop/pkg/domain"
	execsandbox "github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// The sandbox spec is built by execsandbox.BuildSandbox from config; the
// methods here read the live config and pass it in.

// SandboxFor computes the session's sandbox from config, or nil when the
// pool is not sandboxed. exe is the jobshop binary agents call. It may
// create configured rw dirs, so it runs on spawn and in the debug view,
// not for env staleness checks (SandboxKey covers those).
// home, when set, is the mapped user's home (JOB-19).
func (c *Service) SandboxFor(t domain.Ticket, exe, cwd, home string) (*sandbox.Sandbox, error) {
	return c.PoolSandbox(t.Pool, c.d.Root.SessionDir(t.ID), exe, cwd, home)
}

// PoolSandbox is pool's sandbox for a process whose own writable dir is
// own (a session dir, or a command step's dir) and which runs in cwd.
func (c *Service) PoolSandbox(pool, own, exe, cwd, home string) (*sandbox.Sandbox, error) {
	return execsandbox.BuildSandbox(c.d.Config(), pool, own, exe, cwd, home)
}

// SandboxKey is what of the sandbox config feeds EnvHash (see
// execsandbox.Key).
func (c *Service) SandboxKey(pool string) []string {
	return execsandbox.Key(c.d.Config(), pool)
}

// CheckSandboxDNS runs the pool's pasta DNS check once per setting.
func (c *Service) CheckSandboxDNS(pool string, s *sandbox.Sandbox) error {
	return c.d.DNSChecks.Check(c.d.Config(), pool, s)
}

// SessionSandbox shows the sandbox a session's next spawn would get: the
// resolved mounts and the bwrap argv (#262).
func (c *Service) SessionSandbox(ctx context.Context, p rpc.SessionSandboxParams) (rpc.SessionSandboxResult, error) {
	if p.ID == "" {
		return rpc.SessionSandboxResult{}, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	t, err := c.d.Store.Get(ctx, p.ID)
	if err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	if t.Kind != domain.KindSession {
		return rpc.SessionSandboxResult{}, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	spec, exe, home, err := c.d.Sessions.SandboxInputs(t, f)
	if err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	if spec.Sandbox, err = c.SandboxFor(t, exe, spec.Dir, home); err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	res := rpc.SessionSandboxResult{Session: t.ID, Pool: t.Pool, Sandbox: spec.Sandbox}
	if err := c.ApplyIsolation(&spec, t.Pool); err != nil {
		res.Error = err.Error()
	} else if u := c.d.Config().IsolationFor(t.Pool).User; u != nil && u.Slots() > 0 {
		if err := execsandbox.ApplySlot(spec.User, *u, f.Slot); err != nil {
			res.Error = err.Error()
		}
	}
	res.Slot = f.Slot
	res.User, res.Cgroup = spec.User, spec.Cgroup
	if res.Cgroup != nil {
		res.CgroupPath = execsandbox.SessionCgroupDir(c.d.Sessions.Scope, t.ID, res.Cgroup.Driver, res.Cgroup.Parent)
	}
	if spec.Sandbox != nil {
		argv, err := sandbox.Args(*spec.Sandbox, spec.Command, spec.Args, spec.Dir)
		if err != nil && res.Error == "" {
			res.Error = err.Error()
		}
		res.Argv = argv
	}
	return res, nil
}
