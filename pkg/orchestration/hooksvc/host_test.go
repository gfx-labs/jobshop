package hooksvc_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

type stubTickets struct {
	hooksvc.Tickets
	runs map[string]domain.Ticket
}

func (s stubTickets) Get(_ context.Context, id string) (domain.Ticket, error) {
	if tk, ok := s.runs[id]; ok {
		return tk, nil
	}
	return domain.Ticket{}, domain.ErrNotFound
}

func TestHookAppliedWakesPassOnlyForNewSteps(t *testing.T) {
	t.Parallel()
	var passWakes int
	var wokeRuns, removedDirs, changedRuns []string
	tk := stubTickets{runs: map[string]domain.Ticket{
		"run-closed": {ID: "run-closed", Kind: domain.KindRun, Status: domain.StatusClosed},
		"run-open":   {ID: "run-open", Kind: domain.KindRun, Status: domain.StatusOpen},
	}}
	svc := hooksvc.New(tk, hooksvc.Deps{
		Log:          testutil.DiscardLog(),
		WakePass:     func() { passWakes++ },
		WakeRun:      func(id string) { wokeRuns = append(wokeRuns, id) },
		RemoveRunDir: func(id string) { removedDirs = append(removedDirs, id) },
		RunChanged:   func(_ context.Context, id string) { changedRuns = append(changedRuns, id) },
	})

	ctx := t.Context()
	svc.HookApplied(ctx, hooks.Invocation{})
	svc.HookApplied(ctx, hooks.Invocation{Run: "run-open", Plan: &store.Graph{}})
	assert.Zero(t, passWakes, "no new tickets asks for no pass")
	assert.Equal(t, []string{"run-open"}, wokeRuns)
	assert.Empty(t, removedDirs)
	assert.Equal(t, []string{"run-open"}, changedRuns)

	svc.HookApplied(ctx, hooks.Invocation{Run: "run-closed", Plan: &store.Graph{Tickets: []store.NewTicket{{ID: "a"}}}})
	assert.Equal(t, 1, passWakes)
	assert.Equal(t, []string{"run-closed"}, removedDirs, "closed run removes run dir")
	assert.Equal(t, []string{"run-open", "run-closed"}, changedRuns)
}

func TestLinearClientSelection(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{}
	clients := map[string]*linear.Client{
		"eng": linear.New("https://eng.example", nil),
		"ops": linear.New("https://ops.example", nil),
	}
	svc := hooksvc.New(nil, hooksvc.Deps{
		Log:       testutil.DiscardLog(),
		Live:      func() *hooks.Runtime { return &hooks.Runtime{Config: cfg} },
		LinearFor: func(_ *config.Config, name string) *linear.Client { return clients[name] },
	})
	ctx := t.Context()

	_, err := svc.LinearClient(ctx, "")
	require.ErrorContains(t, err, "no Linear identity configured")
	_, err = svc.LinearClient(ctx, "ENG")
	require.ErrorContains(t, err, "no Linear identity covers team ENG")

	// A single Linear identity answers both an empty team and its own team.
	cfg = &config.Config{Identities: map[string]config.Identity{
		"eng": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}},
	}}
	got, err := svc.LinearClient(ctx, "")
	require.NoError(t, err)
	assert.Same(t, clients["eng"], got)
	got, err = svc.LinearClient(ctx, "ENG")
	require.NoError(t, err)
	assert.Same(t, clients["eng"], got)
	_, err = svc.LinearClient(ctx, "OPS")
	require.ErrorContains(t, err, "no Linear identity covers team OPS")

	// Multiple Linear identities require team= when unspecified.
	cfg = &config.Config{Identities: map[string]config.Identity{
		"eng": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}},
		"ops": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"OPS"}},
	}}
	ops, err := svc.LinearClient(ctx, "OPS")
	require.NoError(t, err)
	assert.Same(t, clients["ops"], ops)
	eng, err := svc.LinearClient(ctx, "ENG")
	require.NoError(t, err)
	assert.Same(t, clients["eng"], eng)
	assert.NotSame(t, ops, eng)

	_, err = svc.LinearClient(ctx, "")
	require.ErrorContains(t, err, "pass team=")
	_, err = svc.LinearClient(ctx, "SALES")
	require.ErrorContains(t, err, "no Linear identity covers team SALES")
}
