package control

import (
	"context"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/service"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/knowledgesvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runtime"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Each service starts independently on first use, even without Run.
type services struct {
	chats     lazy[service.Service]
	hooks     lazy[hookRuntime]
	activity  lazy[activity.Service]
	linear    lazy[linearsvc.Service]
	threads   lazy[threads.Engine]
	triggers  lazy[triggers.Engine]
	ingestQ   lazy[queue.Service]
	compress  lazy[journal.Sweeper]
	ship      lazy[journal.Shipper]
	off       lazy[offpass.Calls]
	slots     lazy[slotprovider.Client]
	sessions  lazy[sessionmanager.Manager]
	knowledge lazy[knowledgesvc.Service]
}

type lazy[T any] struct {
	once  sync.Once
	value *T
}

func (l *lazy[T]) get(create func() *T) *T {
	l.once.Do(func() { l.value = create() })
	return l.value
}

func (c *Controller) activitySvc() *activity.Service {
	return c.services.activity.get(func() *activity.Service {
		return activity.New(activityHost{c}, c.log, c.root.Dir)
	})
}

func (c *Controller) queue() *queue.Service {
	return c.services.ingestQ.get(func() *queue.Service { return queue.New(queueHost{c}, c.log) })
}

func (c *Controller) compressor() *journal.Sweeper {
	return c.services.compress.get(func() *journal.Sweeper {
		return &journal.Sweeper{Store: c.store, SessionDir: c.root.SessionDir, Log: c.log}
	})
}

func (c *Controller) shipper() *journal.Shipper {
	return c.services.ship.get(func() *journal.Shipper {
		return journal.NewShipper(journal.ShipOptions{
			Store:      c.store,
			Config:     c.config,
			Now:        c.now,
			After:      c.after,
			SessionDir: c.root.SessionDir,
			Redactor:   func(id string) *redact.Redactor { return c.redactor(sessionEnv(c.root.SessionDir(id))) },
			Log:        c.log,
			Metrics:    c.metrics,
		})
	})
}

func (c *Controller) linearSvc() *linearsvc.Service {
	return c.services.linear.get(func() *linearsvc.Service {
		return linearsvc.New(linearHost{c})
	})
}

func (c *Controller) offCalls() *offpass.Calls {
	return c.services.off.get(func() *offpass.Calls {
		calls := &offpass.Calls{
			Context: func() context.Context { return c.ctx },
			Now:     c.now,
			Wake:    c.wakePass,
			Log:     c.log,
			Metrics: c.metrics,
		}
		if c.backgroundChecks {
			calls.Start = c.wg.Go
		}
		return calls
	})
}

func (c *Controller) slots() *slotprovider.Client {
	return c.services.slots.get(func() *slotprovider.Client {
		return slotprovider.New(slotHost{c}, c.log)
	})
}

func (c *Controller) threadEngine() *threads.Engine {
	return c.services.threads.get(func() *threads.Engine {
		return threads.New(threadsHost{c})
	})
}

func (c *Controller) triggerEngine() *triggers.Engine {
	return c.services.triggers.get(func() *triggers.Engine {
		return triggers.New(triggerHost{c})
	})
}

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
		Escalate: c.ensurePoolEscalation, Tune: c.cgroups.Tune, ReportOrphans: c.reportOrphans, Trace: c.tracing(),
		Swap: func(next runtime.Snapshot) *config.Config {
			c.hookEngine().Remember(next.Runtime)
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
