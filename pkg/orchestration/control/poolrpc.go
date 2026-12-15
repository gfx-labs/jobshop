package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) poolScaleRPC(ctx context.Context, sc scope, p rpc.PoolScaleParams) (any, error) {
	if err := c.requireGrant(sc, "pool-scale", "pool scale"); err != nil {
		return nil, err
	}
	return c.poolService().Scale(ctx, p)
}

func (c *Controller) sessionCordonRPC(ctx context.Context, sc scope, p rpc.SessionCordonParams) (any, error) {
	if err := c.requireGrant(sc, "session-cordon", "session cordon"); err != nil {
		return nil, err
	}
	return c.poolService().Cordon(ctx, sc.actor, p)
}

func (c *Controller) poolUnquarantine(ctx context.Context, sc scope, p rpc.PoolParams) (any, error) {
	if err := c.requireGrant(sc, "pool-unquarantine", "pool unquarantine"); err != nil {
		return nil, err
	}
	return c.poolService().Unquarantine(ctx, p)
}

func (c *Controller) poolShow(_ context.Context, sc scope, p rpc.PoolShowParams) (any, error) {
	if err := c.requireGrant(sc, "pool-list", "pool show"); err != nil {
		return nil, err
	}
	return c.poolService().Show(p)
}

func (c *Controller) poolList(ctx context.Context, sc scope, p rpc.PoolListParams) (any, error) {
	if err := c.requireGrant(sc, "pool-list", "pool list"); err != nil {
		return nil, err
	}
	return c.poolService().List(ctx, p), nil
}

func (c *Controller) resourceAdd(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceAdd, "resource add"); err != nil {
		return nil, err
	}
	return c.poolService().AddSlot(ctx, sc.actor, p)
}

func (c *Controller) resourceRemove(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceRemove, "resource remove"); err != nil {
		return nil, err
	}
	return c.poolService().RemoveSlot(ctx, sc.actor, p)
}

func (c *Controller) resourceUnhealthy(ctx context.Context, sc scope, p rpc.SlotParams) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceUnhealthy, "resource unhealthy"); err != nil {
		return nil, err
	}
	return c.poolService().Unhealthy(ctx, sc.actor, p)
}

func (c *Controller) resourceList(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, rpc.MethodResourceList, "resource list"); err != nil {
		return nil, err
	}
	return c.poolService().Resources(ctx)
}

func (c *Controller) drainPools(ctx context.Context, sc scope, p rpc.DrainParams) (any, error) {
	if err := c.requireGrant(sc, "drain", "drain"); err != nil {
		return nil, err
	}
	return c.poolService().Drain(ctx, p)
}

func (c *Controller) sessionSandbox(ctx context.Context, sc scope, p rpc.SessionSandboxParams) (any, error) {
	if err := requireAdmin(sc, "session sandbox"); err != nil {
		return nil, err
	}
	return c.poolService().SessionSandbox(ctx, p)
}
