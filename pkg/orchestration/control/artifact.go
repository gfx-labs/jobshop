package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/artifacts"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	artifactLabel          = artifacts.Label
	resolutionAcknowledged = artifacts.Acknowledged
)

func (c *Controller) artifactDir(id string) string { return artifacts.Dir(c.root.Dir, id) }

func (c *Controller) artifacts(sc scope) artifacts.Service {
	return artifacts.Service{
		Root: c.root, Store: c.store, Config: c.config, Actor: sc.actor, Project: sc.project, Pool: sc.pool, Session: sc.session, Admin: sc.admin,
		CurrentTicket:  func(ctx context.Context, id string) (domain.Ticket, error) { return c.currentTicket(ctx, sc, id) },
		RedactFile:     func(path string) (bool, error) { return ticketservice.RedactFile(c.redactor(nil), path) },
		RecordRedacted: func(id string) { c.tickets().RecordRedacted(sc.actor, "artifact", id) },
		RedactWrite:    func(id string, texts ...*string) { c.redactWrite(sc, "artifact", id, texts...) }, SetPackMeta: c.tickets().SetPackMeta,
	}
}

func (c *Controller) artifactDeliver(ctx context.Context, sc scope, p rpc.ArtifactDeliverParams) (any, error) {
	return c.artifacts(sc).Deliver(ctx, p)
}

func (c *Controller) artifactList(ctx context.Context, sc scope, p rpc.ArtifactListParams) (any, error) {
	return c.artifacts(sc).List(ctx, p)
}

func (c *Controller) artifactShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	return c.artifacts(sc).Show(ctx, p)
}

func (c *Controller) artifactAck(ctx context.Context, sc scope, p rpc.ArtifactAckParams) (any, error) {
	return c.artifacts(sc).Ack(ctx, p)
}

// pruneArtifacts deletes attachments of artifacts acked longer than
// artifacts.retention ago and marks their files pruned. The ticket stays.
func (c *Controller) pruneArtifacts(ctx context.Context, cfg *config.Config) {
	now := c.now()
	if !c.cleanup.ArtifactsDue(now) {
		return
	}
	n, err := c.pruneArtifactsBefore(ctx, now.Add(-cfg.Artifacts.RetentionDuration()))
	c.logPrune(ctx, "artifact prune", "artifacts pruned", "artifacts", int64(n), err)
}

func (c *Controller) pruneArtifactsBefore(ctx context.Context, cutoff time.Time) (int, error) {
	return c.artifacts(scope{}).PruneBefore(ctx, cutoff)
}
