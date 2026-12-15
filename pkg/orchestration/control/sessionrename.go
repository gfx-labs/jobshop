package control

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// maxDisplayName caps a session display name, in runes.
const maxDisplayName = 120

// sessionRenameRPC sets a session's display name (#626). A session may
// always rename itself; another session needs admin or the
// session-rename grant.
func (c *Controller) sessionRenameRPC(ctx context.Context, sc scope, p rpc.SessionRenameParams) (any, error) {
	if p.ID == "" {
		p.ID = sc.session
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if p.ID != sc.session {
		if err := c.requireGrant(sc, "session-rename", "session rename of another session"); err != nil {
			return nil, err
		}
	}
	name := strings.Join(strings.Fields(p.Name), " ")
	if utf8.RuneCountInString(name) > maxDisplayName {
		return nil, fmt.Errorf("%w: name is longer than %d characters", domain.ErrInvalid, maxDisplayName)
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindSession {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: session %s", domain.ErrClosed, p.ID)
	}
	if err := c.setDisplayName(ctx, sc.actor, p.ID, name); err != nil {
		return nil, err
	}
	return c.sessionInfo(ctx, p.ID)
}

// setDisplayName writes the name with a revision check, so a concurrent
// fields write by the runner is not lost.
func (c *Controller) setDisplayName(ctx context.Context, actor, id, name string) error {
	return c.editSession(ctx, ctx, actor, id, func(f *domain.SessionFields) { f.DisplayName = name })
}
