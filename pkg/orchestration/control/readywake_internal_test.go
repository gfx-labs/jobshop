package control

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// passListCalls makes n open sessions of pool dev, every other one holding
// a ticket, and returns how many List calls one supervise makes.
func passListCalls(t *testing.T, n int) int {
	t.Helper()
	c, _, _ := scanController(t)
	c.metrics = testMetrics(t)
	ctx := t.Context()
	counter := &storetest.CallCounter{Store: c.store}
	c.store = counter
	for i := range n {
		s := storetest.CreateSession(t, c.store, "dev")
		if i%2 == 0 {
			storetest.CreateTicket(t, c.store, store.NewTicket{Title: "t", Pool: "dev"})
			_, _, err := c.store.ClaimNext(ctx, store.ClaimNext{Project: "js", Pool: "dev", Holder: s.ID, Lease: c.leaseDur()})
			require.NoError(t, err)
		}
	}
	counter.Reset()
	c.supervise(ctx, c.config(), c.leaseDur())
	return counter.Lists + counter.Children
}

// TestSuperviseQueriesDoNotGrowWithSessions (JOB-197): the held state for
// heartbeats, gauges and the scale plan is one read per pass, so a pass
// over 20 sessions lists as often as one over 2.
func TestSuperviseQueriesDoNotGrowWithSessions(t *testing.T) {
	t.Parallel()
	few := passListCalls(t, 2)
	many := passListCalls(t, 20)
	assert.Equal(t, few, many, "List calls per supervise pass, 2 sessions vs 20")
	assert.Positive(t, few)
}
