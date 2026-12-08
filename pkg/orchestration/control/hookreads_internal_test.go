package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type hookChildReads struct {
	store.Store
	batches      []int
	points       []string
	pointFailure string
	batchFails   bool
}

var errHookChildRead = errors.New("child read failed")

func (s *hookChildReads) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if len(f.ParentIDs) > 0 {
		s.batches = append(s.batches, len(f.ParentIDs))
		if s.batchFails {
			return nil, errHookChildRead
		}
	}
	if f.ParentID != "" {
		s.points = append(s.points, f.ParentID)
		if f.ParentID == s.pointFailure {
			return nil, errHookChildRead
		}
	}
	return s.Store.List(ctx, f)
}

func hookFixtureTicket(t *testing.T, s store.Store, kind domain.Kind, parent string, fields any) domain.Ticket {
	t.Helper()
	b, e := json.Marshal(fields)
	require.NoError(t, e)
	ticket, e := store.Create(t.Context(), s, "controller", store.NewTicket{Project: "js", Title: "fixture", Kind: kind, ParentID: parent, Fields: b})
	require.NoError(t, e)
	return ticket
}

func pendingHookInvocations(t *testing.T, s store.Store) []hooks.Invocation {
	t.Helper()
	col, e := s.Collection(t.Context(), store.CollectionSpec{Name: "hook_invocations", Index: []store.Field{{Name: "run", Path: "run"}, {Name: "trigger", Path: "trigger"}, {Name: "event", Path: "event.delivery"}}})
	require.NoError(t, e)
	rs, e := col.List(t.Context(), store.RecordFilter{States: []string{"pending"}, Limit: store.NoLimit})
	require.NoError(t, e)
	out := make([]hooks.Invocation, 0, len(rs))
	for _, r := range rs {
		var h hooks.Invocation
		require.NoError(t, json.Unmarshal(r.Value, &h))
		out = append(out, h)
	}
	return out
}

func TestEnqueueRunHookSnapshotsBatched(t *testing.T) {
	t.Parallel()
	c, clock, _ := subController(t)
	ctx := t.Context()
	s := &hookChildReads{Store: c.store}
	c.store = s
	runs := []domain.Ticket{}
	var expectedFirst, expectedSecond, note domain.Ticket
	for i := range 34 {
		clock.advance(time.Second)
		run := hookFixtureTicket(t, s, domain.KindRun, "", domain.RunFields{State: domain.RunRunning, Workflow: "w", Key: fmt.Sprint(i), Automation: &domain.RunAutomation{Digest: "digest", Version: 1, OnStepCompleted: "complete"}})
		runs = append(runs, run)
		if i != 0 && i != 33 {
			continue
		}
		// Create later before earlier and include a non-step child in the read set.
		later := hookFixtureTicket(t, s, domain.KindStep, run.ID, domain.StepFields{Run: run.ID, Step: "later", Index: 2})
		earlier := hookFixtureTicket(t, s, domain.KindStep, run.ID, domain.StepFields{Run: run.ID, Step: "earlier", Index: 1})
		later, e := store.Close(ctx, s, "controller", later.ID, nil, "done")
		require.NoError(t, e)
		earlier, e = store.Close(ctx, s, "controller", earlier.ID, nil, "done")
		require.NoError(t, e)
		if i == 0 {
			expectedFirst, expectedSecond = earlier, later
			note = hookFixtureTicket(t, s, domain.KindTask, run.ID, nil)
		}
	}
	require.NoError(t, c.enqueueRunHooks(ctx))
	assert.Equal(t, []int{32, 2}, s.batches)
	assert.Empty(t, s.points)
	hs := pendingHookInvocations(t, s)
	require.Len(t, hs, 2)
	first := hs[0]
	if first.Run != runs[0].ID {
		first = hs[1]
	}
	require.Equal(t, runs[0].ID, first.Run)
	assert.Equal(t, expectedFirst.ID, first.Step)
	assert.Equal(t, map[string]int64{runs[0].ID: runs[0].Revision, expectedFirst.ID: expectedFirst.Revision, expectedSecond.ID: expectedSecond.Revision, note.ID: note.Revision}, first.ReadSet)
	require.Len(t, first.RunInput.Steps, 2)
	assert.Equal(t, expectedFirst.ID, first.RunInput.Steps[0].TicketID)
	assert.Equal(t, expectedSecond.ID, first.RunInput.Steps[1].TicketID)
	require.NoError(t, c.enqueueRunHooks(ctx))
	assert.Len(t, pendingHookInvocations(t, s), 2, "repeat offers retain the same keys")

	title := "changed after snapshot"
	_, err := s.Update(ctx, "controller", note.ID, store.Update{Title: &title})
	require.NoError(t, err)
	state, err := (hookHost{c}).AdmitHook(ctx, nil, first)
	require.NoError(t, err)
	assert.Equal(t, "superseded", state, "a changed non-step child also invalidates the snapshot")
}

func TestEnqueueRunHookBatchFailurePreservesOffers(t *testing.T) {
	t.Parallel()
	c, clock, _ := subController(t)
	s := &hookChildReads{Store: c.store, batchFails: true}
	c.store = s
	var runs []domain.Ticket
	for i := range 3 {
		clock.advance(time.Second)
		runs = append(runs, hookFixtureTicket(t, s, domain.KindRun, "", domain.RunFields{State: domain.RunRunning, Workflow: "w", Key: fmt.Sprint(i), Automation: &domain.RunAutomation{Digest: "digest", OnStart: "start"}}))
	}
	s.pointFailure = runs[1].ID
	require.ErrorIs(t, c.enqueueRunHooks(t.Context()), errHookChildRead)
	assert.Equal(t, []int{3}, s.batches)
	assert.Equal(t, []string{runs[0].ID, runs[1].ID}, s.points)
	hs := pendingHookInvocations(t, s)
	require.Len(t, hs, 1)
	assert.Equal(t, runs[0].ID, hs[0].Run)
}
