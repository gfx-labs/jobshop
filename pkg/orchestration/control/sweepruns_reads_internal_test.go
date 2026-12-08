package control

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runReadCounter counts List and Get calls by what they ask for.
type runReadCounter struct {
	store.Store
	mu       sync.Mutex
	children int // List by parent
	lists    int // every other List
	gets     int
}

func (s *runReadCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	s.mu.Lock()
	if f.ParentID != "" {
		s.children++
	} else {
		s.lists++
	}
	s.mu.Unlock()
	return s.Store.List(ctx, f)
}

func (s *runReadCounter) Get(ctx context.Context, id string) (domain.Ticket, error) {
	s.mu.Lock()
	s.gets++
	s.mu.Unlock()
	return s.Store.Get(ctx, id)
}

// TestSweepRunsReads (#1403): a sweep of idle running runs reads each
// run once and its steps once, not once per helper of checkRun. The
// counts are of store calls, so the test does not depend on wall time.
func TestSweepRunsReads(t *testing.T) {
	t.Parallel()
	c, _, _ := subController(t)
	cfg := *c.config()
	cfg.Workflows = map[string]config.Workflow{"w": {
		Vars: []string{"n"},
		Steps: []config.Step{
			{ID: "a", Pool: "dev", Title: "A {{.n}}", Prompt: "a"},
			{ID: "b", Pool: "dev", Title: "B {{.n}}", Prompt: "b", Needs: []string{"a"}},
		},
	}}
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	// Install the counter and metrics before any run starts: startRun kicks
	// the hook worker, which reads c.store on another goroutine.
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	rc := &runReadCounter{Store: c.store}
	c.store = rc
	const runs = 5
	admin := scope{admin: true, actor: "admin"}
	for i := range runs {
		_, err := c.runStart(t.Context(), admin, rpc.RunStartParams{Workflow: "w", Vars: map[string]string{"n": strconv.Itoa(i)}, Key: "k" + strconv.Itoa(i)})
		require.NoError(t, err)
	}
	// Let the hook drains finish so their reads are not counted.
	c.wg.Wait()
	rc.mu.Lock()
	rc.children, rc.lists, rc.gets = 0, 0, 0
	rc.mu.Unlock()

	c.sweepRuns(t.Context(), c.config())
	rc.mu.Lock()
	defer rc.mu.Unlock()
	assert.Equal(t, runs, rc.children, "one steps read per run")
	assert.LessOrEqual(t, rc.gets, runs+1, "one run read per run")
	t.Logf("sweep of %d runs: %d child lists, %d other lists, %d gets", runs, rc.children, rc.lists, rc.gets)
}
