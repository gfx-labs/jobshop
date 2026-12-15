package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runtime"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// liveConfig is the config and the lease parsed from it, swapped as one
// value so readers never see a lease from one file and pools from another.
type liveConfig struct {
	cfg     *config.Config
	lease   time.Duration
	hooks   map[string]*hooks.Program
	runtime *hooks.Runtime
}

func liveSnapshot(s runtime.Snapshot) *liveConfig {
	return &liveConfig{cfg: s.Config, lease: s.Lease, hooks: s.Programs, runtime: s.Runtime}
}

// config is the active config. A reload between two reads only means the
// second read sees the new one; each value is never mutated after load.
func (c *Controller) config() *config.Config { return c.live.Load().cfg }

func (c *Controller) leaseDur() time.Duration { return c.live.Load().lease }

// scanner is the active secret rule set (#578). A reload swaps it with
// the config; a reload with bad rules fails and keeps the old one.
func (c *Controller) scanner() *redact.Scanner { return c.config().Redact.Scanner() }

// redactor is the active rule set with env's secret values.
func (c *Controller) redactor(env []string) *redact.Redactor { return c.scanner().Redactor(env) }

func (c *Controller) reloadWith(ctx context.Context, by string, files []string) error {
	r := runtime.Reloader{
		Root: c.root, Log: c.log, Now: c.now, Watch: &c.configWatch, Scheduler: &c.sched, Events: c.events,
		SetResources: c.store.SetResources, Preflight: c.preflightFailures, ForgetTokens: c.minter.Forget,
		Escalate: c.ensurePoolEscalation, Tune: c.cgroups.Tune, ReportOrphans: c.tickets().ReportOrphans, Trace: c.tracing(),
		Swap: func(next runtime.Snapshot) *config.Config {
			c.hooks().Remember(next.Runtime)
			return c.live.Swap(liveSnapshot(next)).cfg
		},
	}
	return r.Reload(ctx, by, files)
}

func (c *Controller) reloadConfig(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, "config-reload", "config reload"); err != nil {
		return nil, err
	}
	if err := c.reloadWith(ctx, "", nil); err != nil {
		return nil, err
	}
	cfg := c.config()
	return rpc.ReloadResult{Pools: len(cfg.Pools), Agents: len(cfg.Agents), Triggers: len(cfg.Triggers), Workflows: len(cfg.Workflows)}, nil
}

// configShow returns the active config, not a fresh read of the file, so
// it shows what the controller runs with after the last good reload.
func (c *Controller) configShow(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, "config-show", "config show"); err != nil {
		return nil, err
	}
	return runtime.Show(c.config())
}
