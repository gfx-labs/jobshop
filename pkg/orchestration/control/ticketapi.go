package control

import (
	"cmp"
	"context"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) upsert(ctx context.Context, sc scope, p rpc.UpsertParams) (any, error) {
	if err := requireAdmin(sc, "ticket upsert"); err != nil {
		return nil, err
	}
	if p.Key == "" {
		return nil, fmt.Errorf("%w: upsert needs a key", domain.ErrInvalid)
	}
	project, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	p.Project = project
	return c.tickets().Upsert(ctx, sc.actor, p, func(ctx context.Context, p rpc.CloseParams) (domain.Ticket, error) {
		v, err := c.closeTicket(ctx, sc, p)
		if err != nil {
			return domain.Ticket{}, err
		}
		return v.(domain.Ticket), nil
	})
}

func (c *Controller) orphaned(ctx context.Context, cfg *config.Config, project string, limit int) ([]domain.Ticket, error) {
	return c.tickets().Orphaned(ctx, cfg, project, limit)
}

func (c *Controller) writeKeyClaim(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	return c.tickets().WriteKeyClaim(ctx, sc.project, sc.actor, p)
}

func (c *Controller) writeKeyFinish(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	return c.tickets().WriteKeyFinish(ctx, sc.project, p)
}

func (c *Controller) secretScan(_ context.Context, _ scope, p rpc.SecretScanParams) (any, error) {
	return c.tickets().SecretScan(p), nil
}

func (c *Controller) redactWrite(sc scope, what, target string, texts ...*string) {
	c.tickets().RedactWrite(cmp.Or(sc.session, sc.actor), what, target, texts...)
}
