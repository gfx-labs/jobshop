package sqlite

import (
	"context"
	"maps"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// readCounts counts the queries run on the reader pool by supervisor
// step (store.WithStep), else by caller (store.WithCaller, key prefixed
// store.CallerPrefix), else "". Each query takes one reader connection, so
// a slow tick's pool_reader_waits can be traced to the step or caller that
// made them (#1523, #1529). The nil value counts nothing.
type readCounts struct {
	mu sync.Mutex
	m  map[string]int64
}

func (r *readCounts) add(ctx context.Context) {
	if r == nil {
		return
	}
	label := store.ReadLabel(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]int64{}
	}
	r.m[label]++
}

// ReadCounts returns the reader-pool queries run since the store opened,
// per supervisor step. The controller diffs it across a slow tick. It is
// nil when reads share the writer connection.
func (s *Store) ReadCounts() map[string]int64 {
	r := s.rc.reads
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.m)
}
