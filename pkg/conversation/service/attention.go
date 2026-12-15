package service

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Attention lists only what waits on a human, across all projects,
// oldest first (#185). Empty when healthy.
func (c *Service) Attention(ctx context.Context, sc rpc.Whoami, _ struct{}) (any, error) {
	if err := c.RequireGrant(sc, "attention", "attention"); err != nil {
		return nil, err
	}
	items, err := c.AttentionItems(ctx, c.Config())
	if err != nil {
		return nil, err
	}
	return rpc.AttentionResult{Items: items}, nil
}

// AttentionItems projects outstanding choices under a single config snapshot.
func (c *Service) AttentionItems(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	return attention.Build(ctx, c.Source(cfg))
}
