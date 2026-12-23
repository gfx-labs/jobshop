package control

import (
	"context"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/knowledgesvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
)

// Each service starts independently on first use, even without Run.
type services struct {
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
	knowledge lazy[knowledgesvc.Service]
	trackers  lazy[issuetracker.Registry]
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

func (c *Controller) trackers() *issuetracker.Registry {
	return c.services.trackers.get(func() *issuetracker.Registry {
		return issuetracker.NewRegistry(
			&linearTracker{c: c},
			&githubIssueTracker{c: c},
			&azdoTracker{c: c},
		)
	})
}

// RegisterTracker registers or replaces an external issue tracker adapter.
func (c *Controller) RegisterTracker(t issuetracker.Tracker) { c.trackers().Register(t) }

// liveConfig is the config and the lease parsed from it, swapped as one
// value so readers never see a lease from one file and pools from another.
type liveConfig struct {
	cfg     *config.Config
	lease   time.Duration
	hooks   map[string]*hooks.Program
	runtime *hooks.Runtime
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
