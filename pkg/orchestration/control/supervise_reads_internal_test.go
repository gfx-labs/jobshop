package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// sessionLists counts the lists of open sessions.
type sessionLists struct {
	store.Store
	n atomic.Int64
}

func (s *sessionLists) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if f.Kind == domain.KindSession && f.Status == domain.StatusOpen {
		s.n.Add(1)
	}
	return s.Store.List(ctx, f)
}

func superviseFixture(t *testing.T, pools int) *Controller {
	t.Helper()
	cfg := &config.Config{
		Projects: map[string]config.Project{"js": {}},
		Agents:   map[string]config.Agent{"fake": {Command: "/bin/false"}},
		Pools:    map[string]config.Pool{},
	}
	for i := range pools {
		cfg.Pools[fmt.Sprint("pool", i)] = config.Pool{Agent: "fake", Dir: t.TempDir(), Project: "js", MaxSessions: 100}
	}
	c := fixtureController(t, config.Root{Dir: t.TempDir()}, cfg, defaultClock(), nil)
	c.metrics = testMetrics(t)
	c.metricsServing = true
	return c
}

// TestSuperviseListsSessionsOnce (#1523): the gauges and every pool's scale
// plan share one list of open sessions, however many pools there are.
func TestSuperviseListsSessionsOnce(t *testing.T) {
	t.Parallel()
	lists := func(pools int) int64 {
		c := superviseFixture(t, pools)
		sl := &sessionLists{Store: c.store}
		c.store = sl
		c.supervise(t.Context(), c.config(), c.leaseDur())
		return sl.n.Load()
	}
	assert.Equal(t, int64(1), lists(1))
	assert.Equal(t, int64(1), lists(8), "8 pools list open sessions as often as 1")
}

// TestSuperviseReadsDoNotGrowWithTickets (#1523): store reads in one
// supervise pass do not depend on how many tickets, runs or sessions exist.
func TestSuperviseReadsDoNotGrowWithTickets(t *testing.T) {
	t.Parallel()
	reads := func(n int) int {
		c := superviseFixture(t, 4)
		counter := &storetest.CallCounter{Store: c.store}
		c.store = counter
		for i := range n {
			run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
			mkTicket(t, c, store.NewTicket{Title: "task", Pool: fmt.Sprint("pool", i%4), ParentID: run.ID})
			s := storetest.CreateSession(t, c.store, fmt.Sprint("pool", i%4))
			if i%2 == 0 {
				_, _, err := c.store.ClaimNext(t.Context(), store.ClaimNext{Project: "js", Pool: fmt.Sprint("pool", i%4), Holder: s.ID, Lease: c.leaseDur()})
				require.NoError(t, err)
			}
		}
		counter.Reset()
		c.supervise(t.Context(), c.config(), c.leaseDur())
		return counter.Total()
	}
	few, many := reads(2), reads(24)
	assert.Equal(t, few, many, "reads in one supervise pass, 2 vs 24 of each")
	assert.Positive(t, few)
}
