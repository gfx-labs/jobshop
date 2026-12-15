package controlapi

import (
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Forbidden wraps a denial for the RPC error mapper.
func Forbidden(format string, args ...any) error {
	return fmt.Errorf("%w: %s", rpc.ErrForbidden, fmt.Sprintf(format, args...))
}

// RequireAdmin checks for the admin socket, not a pool grant.
func RequireAdmin(sc rpc.Whoami, what string) error {
	if !sc.Admin {
		return Forbidden("%s needs the admin socket", what)
	}
	return nil
}

// Read the live config per call so a reload can revoke a grant immediately.
func (c *Service) hasGrant(sc rpc.Whoami, method string) bool {
	if sc.Admin {
		return true
	}
	p, ok := c.Config().Pools[sc.Pool]
	return ok && p.Allows(method)
}

// RequireGrant checks a named method against the current pool grants.
func (c *Service) RequireGrant(sc rpc.Whoami, method, what string) error {
	if c.hasGrant(sc, method) {
		return nil
	}
	return Forbidden("%s needs the admin socket or pool admin grant %q", what, method)
}

// Project picks the request's project: a session is pinned to its own.
func (c *Service) Project(sc rpc.Whoami, asked string) (string, error) {
	if !sc.Admin {
		if asked != "" && asked != sc.Project {
			return "", Forbidden("session is scoped to project %s", sc.Project)
		}
		return sc.Project, nil
	}
	if asked == "" {
		asked = c.Config().DefaultProject
	}
	if asked == "" {
		return "", fmt.Errorf("%w: no project given and no default_project configured", domain.ErrInvalid)
	}
	if _, ok := c.Config().Projects[asked]; !ok {
		return "", fmt.Errorf("%w: unknown project %q", domain.ErrInvalid, asked)
	}
	return asked, nil
}

// Authorize applies a validated actor override to this request only (#515).
func Authorize(sc rpc.Whoami, actor string) (rpc.Whoami, error) {
	if actor == "" {
		return sc, nil
	}
	if !sc.Admin {
		return rpc.Whoami{}, Forbidden("only the admin socket can set _meta.actor")
	}
	if err := rpc.ValidActor(actor); err != nil {
		return rpc.Whoami{}, err
	}
	sc.Actor = actor
	return sc, nil
}
