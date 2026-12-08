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
	if f.ParentID != "" || len(f.ParentIDs) != 0 {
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

// TestSweepRunsReads: a sweep of idle running runs reads the runs and
// children in batches. The counts do not depend on wall time.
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
	const runs = 33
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
	assert.Equal(t, 2, rc.children, "33 runs use two bounded child snapshots")
	assert.Zero(t, rc.gets, "idle runs do not need to be re-read")
	t.Logf("sweep of %d runs: %d child lists, %d other lists, %d gets", runs, rc.children, rc.lists, rc.gets)
}

// A sweep still repairs a run whose final step closed without a step event.
func TestSweepRunsRepairsMissedCompletion(t *testing.T) {
	t.Parallel()
	c, _, _ := subController(t)
	cfg := *c.config()
	cfg.Workflows = map[string]config.Workflow{"w": {Steps: []config.Step{{ID: "a", Pool: "dev", Title: "A", Prompt: "a"}}}}
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	for _, key := range []string{"ready", "idle"} {
		_, err := c.runStart(t.Context(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "w", Key: key})
		require.NoError(t, err)
	}
	c.wg.Wait()
	ready, err := store.FindOne(t.Context(), c.store, store.Filter{Kind: domain.KindRun, Key: "ready"})
	require.NoError(t, err)
	idle, err := store.FindOne(t.Context(), c.store, store.Filter{Kind: domain.KindRun, Key: "idle"})
	require.NoError(t, err)
	steps, err := store.Children(t.Context(), c.store, ready.ID)
	require.NoError(t, err)
	require.Len(t, steps, 1)
	_, err = store.Close(t.Context(), c.store, "controller", steps[0].ID, nil, "done")
	require.NoError(t, err)
	c.sweepRuns(t.Context(), c.config())
	ready, err = c.store.Get(t.Context(), ready.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusClosed, ready.Status)
	assert.Equal(t, "done", ready.Resolution)
	idle, err = c.store.Get(t.Context(), idle.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusOpen, idle.Status)
}
