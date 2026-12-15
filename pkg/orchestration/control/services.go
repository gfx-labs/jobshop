package control

import (
	"context"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/conversation/service"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/browse"
	"github.com/gfx-labs/jobshop/pkg/orchestration/controlapi"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/orchestration/poolservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/journal/compress"
	"github.com/gfx-labs/jobshop/pkg/storage/journal/ship"
)

// Each service starts independently on first use, even without Run.
type services struct {
	chats    lazy[service.Service]
	hooks    lazy[hooksvc.Service]
	apiHost  lazy[controlapi.Host]
	apiClose lazy[controlapi.CloseHost]
	tracker  lazy[tracker.Service]
	ingestQ  lazy[queue.Service]
	compress lazy[compress.Sweeper]
	ship     lazy[ship.Shipper]
	off      lazy[offpass.Calls]
	pools    lazy[poolservice.Service]
	tickets  lazy[ticketservice.Service]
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
	return c.tracker().Activity
}

func (c *Controller) browseService() *browse.Service {
	return c.tracker().Browse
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
	return c.tracker().Linear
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

func (c *Controller) poolService() *poolservice.Service {
	return c.services.pools.get(func() *poolservice.Service { return newPoolService(c) })
}

func (c *Controller) threadEngine() *threads.Engine {
	return c.tracker().Threads
}

func (c *Controller) triggerEngine() *triggers.Engine {
	return c.tracker().Triggers
}
