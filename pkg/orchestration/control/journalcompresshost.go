package control

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/storage/journal/compress"
)

// compressor is the journal compression sweeper (#631,
// pkg/storage/journal/compress), made on first use so controllers built
// without Run get one too.
func (c *Controller) compressor() *compress.Sweeper {
	c.compressOnce.Do(func() {
		c.compress = compress.New(compressHost{journalHost{c}}, c.log)
	})
	return c.compress
}

// maybeCompressJournals is the tick step: it starts a sweep when due.
func (c *Controller) maybeCompressJournals(_ context.Context, passCfg *config.Config) {
	c.compressor().Maybe(passCfg.Journal.Compress)
}

// compressHost is the controller as compress.Host.
type compressHost struct{ journalHost }

func (h compressHost) Go(f func())              { h.c.wg.Go(f) }
func (h compressHost) Context() context.Context { return h.c.ctx }
