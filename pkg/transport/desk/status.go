package desk

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// status is GET /api/status: the status.summary read, unchanged (#1461).
// The summary spans all projects, so the controller refuses callers
// without the attention grant; that is a 403 here, not a bad gateway.
func (s *Server) status(r *http.Request) (any, error) {
	var out rpc.StatusSummary
	if err := s.ctl.Call(r.Context(), rpc.MethodStatusSummary, struct{}{}, &out); err != nil {
		if errors.Is(err, rpc.ErrForbidden) {
			return nil, fmt.Errorf("%w: %w", errForbidden, err)
		}
		return nil, err
	}
	return out, nil
}
