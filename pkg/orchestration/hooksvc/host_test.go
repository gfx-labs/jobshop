package hooksvc_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/gfx-labs/jobshop/pkg/domain"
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
