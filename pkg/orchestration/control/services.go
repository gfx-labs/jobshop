package control

import (
	"context"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/browse"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/journal/compress"
	"github.com/gfx-labs/jobshop/pkg/storage/journal/ship"
)

// Each service starts independently on first use, even without Run.
type services struct {
	activity   lazy[activity.Service]
	browse     lazy[browse.Service]
	hookEngine lazy[hooks.Engine]
	ingestQ    lazy[queue.Service]
	compress   lazy[compress.Sweeper]
	ship       lazy[ship.Shipper]
	linSvc     lazy[linearsvc.Service]
	off        lazy[offpass.Calls]
	slotClient lazy[slotprovider.Client]
	threadsEng lazy[threads.Engine]
	trig       lazy[triggers.Engine]
	hookDrain  lazy[hooks.Worker]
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
	return c.services.activity.get(func() *activity.Service { return activity.New(activityHost{c}, c.log, c.root.Dir) })
}

func (c *Controller) browseService() *browse.Service {
	return c.services.browse.get(func() *browse.Service { return browse.New(browseHost{trackerClients{c}}, c.log) })
}

func (c *Controller) hooks() *hooks.Engine {
	return c.services.hookEngine.get(func() *hooks.Engine { return hooks.New(c.store, hookHost{c}, c.root.Dir, c.now, c.log) })
}

func (c *Controller) queue() *queue.Service {
	return c.services.ingestQ.get(func() *queue.Service { return queue.New(queueHost{c}, c.log) })
}

func (c *Controller) compressor() *compress.Sweeper {
	return c.services.compress.get(func() *compress.Sweeper { return compress.New(compressHost{journalHost{c}}, c.log) })
}

func (c *Controller) shipper() *ship.Shipper {
	return c.services.ship.get(func() *ship.Shipper { return ship.New(shipHost{journalHost{c}}, c.log, c.metrics) })
}

func (c *Controller) linearSvc() *linearsvc.Service {
	return c.services.linSvc.get(func() *linearsvc.Service { return linearsvc.New(linearHost{engineHost{c}}) })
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
	return c.services.slotClient.get(func() *slotprovider.Client { return slotprovider.New(slotHost{c}, c.log) })
}

func (c *Controller) threadEngine() *threads.Engine {
	return c.services.threadsEng.get(func() *threads.Engine { return threads.New(threadsHost{engineHost{c}}) })
}

func (c *Controller) triggerEngine() *triggers.Engine {
	return c.services.trig.get(func() *triggers.Engine { return triggers.New(triggerHost{engineHost{c}}) })
}

func (c *Controller) hookWorker() *hooks.Worker {
	return c.services.hookDrain.get(func() *hooks.Worker {
		return &hooks.Worker{
			Go:      func(f func()) { c.wg.Go(f) },
			Context: func() context.Context { return c.ctx },
			Enqueue: c.enqueueRunHooks,
			Process: func(ctx context.Context) (bool, error) { return c.hooks().Process(ctx) },
			Log:     c.log,
		}
	})
}
