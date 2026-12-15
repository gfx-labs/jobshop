package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// maybeCompressJournals is the tick step: it starts a sweep when due.
func (c *Controller) maybeCompressJournals(_ context.Context, passCfg *config.Config) {
	c.compressor().Maybe(passCfg.Journal.Compress)
}

// compressHost is the controller as compress.Host.
type compressHost struct{ journalHost }

func (h compressHost) Go(f func())              { h.c.wg.Go(f) }
func (h compressHost) Context() context.Context { return h.c.ctx }
