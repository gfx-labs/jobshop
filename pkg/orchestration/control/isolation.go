package control

import (
	"context"
	"fmt"
	"strings"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Per-pool isolation (#388): a pool with isolation.user runs its agents
// as a mapped host uid/gid, one with isolation.limits in its own cgroup
// v2 with limits, and sandbox.network pasta gives a filtered network.
// acphost does the work and pkg/execution/sandbox holds the mechanics;
// this file reads the pool's config and builds the spec. With no
// isolation config nothing here runs.

// resolutionOOM ends a session whose agent the memory limit killed.
const resolutionOOM = "oom"

// applyIsolation sets spec.User and spec.Cgroup for pool. A pool with
// limits on a host without a delegated cgroup gets a permanent error, so
// the spawn quarantines that pool with one escalation (#146).
func (c *Controller) applyIsolation(spec *host.Spec, pool string) error {
	cfg := c.config()
	iso := cfg.IsolationFor(pool)
	if u := iso.User; u != nil {
		hu, err := sandbox.UserFor(*u)
		if err != nil {
			return host.Permanentf("%w", err)
		}
		spec.User = hu
	}
	hc, err := c.cgroups.Pool(cfg, pool)
	if err != nil {
		return host.Permanentf("%w", err)
	}
	spec.Cgroup = hc
	return nil
}

// isolationKey is what of the isolation config feeds EnvHash, so a reload
// that changes it respawns idle sessions. Empty without isolation.
func (c *Controller) isolationKey(pool string) []string {
	cfg := c.config()
	iso := cfg.IsolationFor(pool)
	var key []string
	if u := iso.User; u != nil {
		key = append(key, fmt.Sprintf("JOBSHOP_ISOLATION_USER=%d:%d>%d:%d groups=%s per_session=%d", u.UID, u.GIDOrUID(), u.MapUID, u.MapGID, strings.Join(u.Groups, ","), u.Slots()))
	}
	if l := iso.Limits; l != nil {
		key = append(key, fmt.Sprintf("JOBSHOP_ISOLATION_LIMITS=cpu=%s mem=%s high=%s swap=%s pids=%d", l.CPU, l.Memory, l.MemoryHigh, l.Swap, l.Pids))
	}
	// A driver change moves idle agents to the new kind of cgroup. The
	// cgroupfs default adds nothing, so existing hashes stay.
	if slice := sandbox.AgentSlice(cfg.Limits, iso.Limits); slice != "" {
		key = append(key, "JOBSHOP_ISOLATION_SCOPE="+slice)
	}
	return key
}

// recordCgroupMetrics sums the live session cgroups per pool. Called each
// tick; a no-op without a sessions cgroup.
func (c *Controller) recordCgroupMetrics(ctx context.Context, cfg *config.Config, pools map[string][]string) {
	if c.metrics == nil {
		return
	}
	for pool, ids := range pools {
		sum, ok := c.cgroups.PoolStats(cfg, c.sessionScope, pool, ids)
		if !ok {
			continue
		}
		attrs := metric.WithAttributes(telemetry.AttrPool.String(pool))
		c.metrics.CgroupMemory.Record(ctx, sum.Memory, attrs)
		c.metrics.CgroupCPU.Record(ctx, sum.CPUUsec, attrs)
		c.metrics.CgroupOOMKills.Record(ctx, sum.OOMKills, attrs)
	}
}

func (c *Controller) sessionScope(id string) string {
	iso, ok, err := host.ReadIsolation(c.root.SessionDir(id))
	if !ok || err != nil || iso.Cgroup == nil {
		return ""
	}
	return iso.Cgroup.Dir
}
