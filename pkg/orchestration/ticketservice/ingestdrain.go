package ticketservice

import (
	"context"

	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// IngestDrain runs a single drain pass, optionally from a caller-selected spool.
func (s *Service) IngestDrain(ctx context.Context, p rpc.IngestDrainParams) (rpc.IngestDrainResult, error) {
	var res ingest.DrainResult
	var err error
	if p.Spool != "" {
		res, err = s.Queue.DrainFile(ctx, s.Root.Path(p.Spool))
	} else {
		res, err = s.Queue.DrainOnce(ctx)
	}
	if err != nil {
		return rpc.IngestDrainResult{}, err
	}
	return rpc.IngestDrainResult{Moved: res.Moved, Fresh: res.Fresh, Bad: res.Bad}, nil
}
