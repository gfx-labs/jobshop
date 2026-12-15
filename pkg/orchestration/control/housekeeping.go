package control

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runtime"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
)

func (c *Controller) housekeeping() {
	work := runtime.Housekeeping{
		Tracing: c.tracing(), Schedule: &c.cleanup, Now: c.now, Config: c.config,
		ScanSessions: c.scanSessions, PruneSessions: c.pruneSessions, PruneSync: c.pruneSync,
		PruneArtifacts: c.pruneArtifacts, ExpireLearnings: c.expireLearnings, CompressJournals: c.maybeCompressJournals,
		PruneInbox: func(ctx context.Context, before time.Time) (int64, error) {
			return ingest.InboxPrune(ctx, c.store, before)
		},
		PruneWriteKeys: func(ctx context.Context, before time.Time) (int64, error) {
			return writekey.Prune(ctx, c.store, before)
		},
		Maintain: c.store.Maintain,
	}
	work.Run(c.ctx)
}

func (c *Controller) logPrune(ctx context.Context, failure, success, key string, n int64, err error) {
	runtime.LogPrune(ctx, c.log, failure, success, key, n, err)
}
