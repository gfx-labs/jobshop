package controlapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/controlapi"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type storeAttentionSource struct {
	st  store.Store
	now func() time.Time
}

func (s storeAttentionSource) Now() time.Time { return s.now() }
func (s storeAttentionSource) Ticket(ctx context.Context, id string) (domain.Ticket, error) {
	return s.st.Get(ctx, id)
}
func (s storeAttentionSource) Steps(ctx context.Context, run string) ([]domain.Ticket, error) {
	return s.st.List(ctx, store.Filter{Kind: domain.KindStep, ParentID: run})
}
func (s storeAttentionSource) LabeledOpen(ctx context.Context, label string) ([]domain.Ticket, error) {
	return s.st.List(ctx, store.Filter{Label: label, Statuses: domain.OpenStatuses, Limit: store.NoLimit})
}
func (s storeAttentionSource) NeedsHumanRuns(ctx context.Context) ([]domain.Ticket, error) {
	return s.st.List(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunNeedsHuman, Order: store.OrderNewest, Limit: store.NoLimit})
}
func (s storeAttentionSource) TimedOut(context.Context) ([]attention.Waiting, error) { return nil, nil }
func (s storeAttentionSource) Subsystems(context.Context) ([]rpc.AttentionItem, error) {
	return nil, nil
}
func (s storeAttentionSource) Stale(context.Context) ([]rpc.AttentionItem, error) { return nil, nil }
func (s storeAttentionSource) Health() attention.Health                           { return attention.Health{} }

func newStatusService(t *testing.T) (*controlapi.Service, store.Store, *clock.Fake) {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	cfg := &config.Config{Pools: map[string]config.Pool{"dev": {}, "plan": {Admin: []string{"attention"}}}}
	svc := &controlapi.Service{
		Host: &controlapi.Host{Config: func() *config.Config { return cfg }},
		Pass: controlapi.Pass{Now: clk.Now, Store: st},
	}
	svc.DeskHost.AttentionSource = func() attention.Source { return storeAttentionSource{st: svc.Store, now: clk.Now} }
	return svc, st, clk
}

func seedRun(t *testing.T, st store.Store, n int, merged bool) domain.Ticket {
	t.Helper()
	run := storetest.CreateRun(t, st, "work", fmt.Sprintf("issue-%d", n),
		json.RawMessage(fmt.Sprintf(`{"github":{"repo":"acme/widget","issue":%d}}`, n)))
	step := storetest.CreateStep(t, st, run.ID, "do", "dev", 0)
	if merged {
		storetest.AddComment(t, st, "controller", step.ID, fmt.Sprintf("Wait (merge of PR %d) ended: condition met: acme/widget#%d merged", n, n))
	}
	return run
}

func TestStatusSummaryGrant(t *testing.T) {
	t.Parallel()
	svc, _, _ := newStatusService(t)
	ctx := t.Context()
	_, err := svc.StatusSummary(ctx, rpc.Whoami{Pool: "dev", Project: "js", Actor: "s"}, struct{}{})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	_, err = svc.StatusSummary(ctx, rpc.Whoami{Pool: "plan", Project: "js", Actor: "s"}, struct{}{})
	require.NoError(t, err)
	_, err = svc.StatusSummary(ctx, rpc.Whoami{Admin: true}, struct{}{})
	require.NoError(t, err)
}

func TestStatusSummaryStoreWiring(t *testing.T) {
	t.Parallel()
	svc, st, clk := newStatusService(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}

	res, err := svc.StatusSummary(ctx, admin, struct{}{})
	require.NoError(t, err)
	empty := res.(rpc.StatusSummary)
	assert.False(t, empty.Targets.Available)
	assert.NotEmpty(t, empty.Targets.Reason)
	assert.Empty(t, empty.InFlight.Workflows)

	merged := seedRun(t, st, 7, true)
	seedRun(t, st, 8, false)
	clk.Advance(time.Hour)
	blocked := storetest.CreateTicket(t, st, store.NewTicket{Title: "stuck", Labels: []string{triggers.BlockedLabel}})
	q := storetest.CreateTicket(t, st, store.NewTicket{Title: "which way", Labels: []string{triggers.NeedsHumanLabel}})
	clk.Advance(time.Hour)

	res, err = svc.StatusSummary(ctx, admin, struct{}{})
	require.NoError(t, err)
	got := res.(rpc.StatusSummary)
	require.Len(t, got.InFlight.Workflows, 1)
	require.Len(t, got.InFlight.Workflows[0].Runs, 2)
	require.Len(t, got.Merged.PRs, 1)
	assert.Equal(t, merged.ID, got.Merged.PRs[0].Run)
	assert.Equal(t, "acme/widget#7", got.Merged.PRs[0].Ref)
	require.Len(t, got.Blocked.Items, 1)
	assert.Equal(t, blocked.ID, got.Blocked.Items[0].ID)
	require.Len(t, got.Decisions.Items, 1)
	assert.Equal(t, q.ID, got.Decisions.Items[0].Item.ID)
	assert.InDelta(t, time.Hour.Seconds(), got.Decisions.Items[0].AgeSeconds, 1)
}

func TestStatusSummaryQueriesDoNotGrowWithRuns(t *testing.T) {
	t.Parallel()
	count := func(n int) int {
		svc, st, _ := newStatusService(t)
		for i := 1; i <= n; i++ {
			seedRun(t, st, i, true)
		}
		counter := &storetest.CallCounter{Store: st}
		svc.Store = counter
		res, err := svc.StatusSummary(t.Context(), rpc.Whoami{Admin: true}, struct{}{})
		require.NoError(t, err)
		require.Len(t, res.(rpc.StatusSummary).Merged.PRs, n)
		return counter.Total()
	}
	few, many := count(1), count(8)
	assert.Equal(t, few, many, "store calls for 1 run vs 8")
	assert.Positive(t, few)
}
