package ticketservice_test

import (
	"context"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type ticketStore struct{ store.Store }

func (s ticketStore) Create(ctx context.Context, actor string, nt store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, s.Store, actor, nt)
}

func (s ticketStore) AddComment(ctx context.Context, actor, id, body string) (domain.Comment, error) {
	return store.AddComment(ctx, s.Store, actor, id, body)
}

// TestStaleAttention (#495): an open ticket no pool will claim is listed once
// older than attention.orphan_age, with a close hint, and respects config.
func TestStaleAttention(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	ctx := t.Context()
	cfg := &config.Config{
		Pools: map[string]config.Pool{"dev": {}},
	}
	svc := &ticketservice.Service{Store: ticketStore{st}, Clock: clk, Log: testutil.DiscardLog()}

	none := storetest.CreateTicket(t, st, store.NewTicket{Title: "Self-deploy stalled"})
	gone := storetest.CreateTicket(t, st, store.NewTicket{Title: "old pool", Pool: "removed"})
	storetest.CreateTicket(t, st, store.NewTicket{Title: "claimable", Pool: "dev"})
	human := storetest.CreateTicket(t, st, store.NewTicket{Title: "ask", Labels: []string{attention.NeedsHumanLabel}})

	stale := func() []rpc.AttentionItem {
		t.Helper()
		items, err := svc.StaleAttention(ctx, cfg)
		require.NoError(t, err)
		return items
	}
	assert.Empty(t, stale(), "younger than the 72h default")

	clk.Advance(71 * time.Hour)
	assert.Empty(t, stale(), "still younger than orphan_age")

	clk.Advance(2 * time.Hour)
	got := stale()
	require.Len(t, got, 3)
	byID := map[string]rpc.AttentionItem{}
	for _, it := range got {
		assert.Equal(t, rpc.AttentionStale, it.Kind)
		byID[it.ID] = it
	}
	assert.Contains(t, byID[none.ID].Title, "no claimable pool (no_pool) for 73h0m0s")
	assert.Contains(t, byID[none.ID].Title, "jobshop close "+none.ID+" -r cancelled")
	assert.Contains(t, byID[gone.ID].Title, "(unknown_pool)")
	assert.Contains(t, byID, human.ID)
	assert.Len(t, stale(), 3, "a second call lists the same items, not more")

	cfg.Attention.OrphanAge = "200h"
	assert.Empty(t, stale(), "orphan_age is read from config")
	cfg.Attention.OrphanAge = "off"
	assert.Empty(t, stale())
}
