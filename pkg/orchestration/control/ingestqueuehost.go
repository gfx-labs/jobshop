package control

import (
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

// queueHost is the controller as queue.Host.
type queueHost struct{ c *Controller }

func (h queueHost) Clock() clock.Clock               { return h.c.clk() }
func (h queueHost) Store() ingest.InboxStore         { return h.c.store }
func (h queueHost) SpoolPath() string                { return h.c.config().Ingest.SpoolPath(h.c.root) }
func (h queueHost) WakeWaits(its []domain.InboxItem) { h.c.wakeWaitsFor(its) }
func (h queueHost) Drained(its []domain.InboxItem)   { h.c.linearSvc().Delivered(its) }
