package ticketservice

import (
	"context"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Idempotency keys for tracker writes (#280). The CLI claims a key before
// it sends a write and stores the result after, so a retry after an
// unknown outcome returns the stored record instead of posting twice.
// Keys are stored per project: a session's key cannot collide with
// another project's.

func writeKeyName(project, key string) string {
	if project == "" {
		project = "admin"
	}
	return project + "/" + strings.TrimSpace(key)
}

// WriteKeyClaim returns the caller's key and the scoped key used for recovery.
func (s *Service) WriteKeyClaim(ctx context.Context, project, actor string, p rpc.WriteKeyParams) (store.WriteKey, error) {
	if strings.TrimSpace(p.Key) == "" {
		return store.WriteKey{}, fmt.Errorf("%w: writekey.claim needs a key", domain.ErrInvalid)
	}
	k, err := writekey.Claim(ctx, s.Store, writeKeyName(project, p.Key), p.Op, actor)
	if err != nil {
		return store.WriteKey{}, err
	}
	k.Scoped = k.Key
	k.Key = p.Key
	return k, nil
}

// WriteKeyFinish records the first result for a claimed tracker write.
func (s *Service) WriteKeyFinish(ctx context.Context, project string, p rpc.WriteKeyParams) (store.WriteKey, error) {
	if strings.TrimSpace(p.Key) == "" || p.Result == "" {
		return store.WriteKey{}, fmt.Errorf("%w: writekey.finish needs a key and a result", domain.ErrInvalid)
	}
	k, err := writekey.Finish(ctx, s.Store, writeKeyName(project, p.Key), p.Result)
	if err != nil {
		return store.WriteKey{}, err
	}
	k.Key = p.Key
	return k, nil
}
