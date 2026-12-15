package control

import (
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// grantSessionClose lets a pool close sessions in its project.
const grantSessionClose = "session-close"

func (c *Controller) sessionCloseRPC(ctx context.Context, sc scope, p rpc.SessionCloseParams) (any, error) {
	if err := c.requireGrant(sc, grantSessionClose, "session close"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if p.ID == sc.session {
		// stopRunner would wait for the turn that is making this call.
		return nil, fmt.Errorf("%w: a session cannot close itself; close or release its ticket instead", domain.ErrInvalid)
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindSession {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	if !sc.admin && t.Project != sc.project {
		return nil, forbidden("session %s is not in project %s", p.ID, sc.project)
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: session %s", domain.ErrClosed, p.ID)
	}
	return c.sessions().Close(ctx, sc.actor, p)
}
