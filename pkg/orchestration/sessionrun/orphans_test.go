package sessionrun

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/execution/session"
)

// TestScanSessionsParallelProbe (#1354): a walk with many directories to
// probe overlaps the probes, but still reports each directory once, in
// directory order, with the same orphans as a sequential walk. The first
// probe waits for a second one to start, so a sequential walk would hang.
func TestScanSessionsParallelProbe(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	s := Scanner{State: &ScanState{}, Dir: func(id string) string { return filepath.Join(root, id) }, Now: time.Now}
	n := session.ParallelProbeMin * 3
	var ids, live []string
	for i := range n {
		id := fmt.Sprintf("js-s-%04d", i)
		require.NoError(t, os.MkdirAll(s.Dir(id), 0o700))
		ids = append(ids, id)
		if i%50 == 7 {
			live = append(live, id)
		}
	}
	var mu sync.Mutex
	probes := map[string]int{}
	overlap := make(chan struct{})
	var first atomic.Bool
	var release sync.Once
	s.HostAlive = func(dir string) bool {
		id := filepath.Base(dir)
		mu.Lock()
		probes[id]++
		mu.Unlock()
		if first.CompareAndSwap(false, true) {
			<-overlap
		} else {
			release.Do(func() { close(overlap) })
		}
		return slices.Contains(live, id)
	}
	var seen []string
	closed := func(context.Context, string) bool { return false }
	got := s.walk(t.Context(), nil, closed, func(id string, _ time.Duration) { seen = append(seen, id) })
	assert.Equal(t, live, got, "orphans keep directory order")
	assert.Equal(t, ids, seen, "each reports every directory once, in order")
	for _, id := range ids {
		assert.Equal(t, 1, probes[id], id)
	}
}
