package sessionmanager

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// SetDisplayName writes the name with a revision check, so a concurrent
// fields write by the runner is not lost.
func (c *Manager) SetDisplayName(ctx context.Context, actor, id, name string) error {
	return c.editSession(ctx, ctx, actor, id, func(f *domain.SessionFields) { f.DisplayName = name })
}
