package runservice_test

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type storeTickets struct{ store.Store }

func (s storeTickets) Children(ctx context.Context, id string) ([]domain.Ticket, error) {
	return store.Children(ctx, s.Store, id)
}

func (s storeTickets) OpenRun(ctx context.Context, wf, key string) (domain.Ticket, error) {
	return store.FindOne(ctx, s.Store, store.Filter{Kind: domain.KindRun, Workflow: wf, Key: key, Statuses: domain.OpenStatuses})
}

func (s storeTickets) OpenBatch(ctx context.Context, wf, key string) (domain.Ticket, error) {
	return store.FindOne(ctx, s.Store, store.Filter{Kind: domain.KindBatch, Workflow: wf, Key: key, Statuses: domain.OpenStatuses})
}

func (s storeTickets) Edges(ctx context.Context, id string) ([]domain.Edge, error) {
	return store.Edges(ctx, s.Store, id)
}

func (s storeTickets) Comments(ctx context.Context, id string) ([]domain.Comment, error) {
	return store.Comments(ctx, s.Store, id)
}

func (s storeTickets) AddComment(ctx context.Context, actor, id, body string) (domain.Comment, error) {
	return store.AddComment(ctx, s.Store, actor, id, body)
}

func newRunService(t *testing.T) (*runservice.Service, store.Store, *storetest.CallCounter) {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	rc := &storetest.CallCounter{Store: st}
	svc := &runservice.Service{
		Store:               storeTickets{rc},
		RunMu:               &sync.Mutex{},
		CommentMu:           &sync.Mutex{},
		Log:                 testutil.DiscardLog(),
		Clock:               clk,
		Wakes:               &workflow.Wakes{},
		Intake:              func(context.Context, *config.Config, workflow.RunPlan) error { return nil },
		KickHooks:           func() {},
		RecordRunFinding:    func(context.Context, domain.Ticket, domain.RunFields) {},
		EscalateFailedSteps: func(context.Context, *config.Config, []domain.Ticket) {},
		EscalateRun:         func(context.Context, *config.Config, string) bool { return false },
		EscalationClosed:    func(context.Context, domain.Ticket) {},
		Unblock:             func(context.Context, domain.Ticket) {},
		RemoveRunDir:        func(string) {},
		SweepRunDirs:        func() {},
	}
	return svc, st, rc
}

var _ clock.Clock = (*clock.Fake)(nil)

func TestCloseDerivedStaleSnapshot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc, st, _ := newRunService(t)
	esc := storetest.CreateTicket(t, st, store.NewTicket{Title: "escalation"})
	stale := esc
	storetest.Claim(t, st, esc.ID, "human-1")

	svc.CloseDerived(ctx, stale, runservice.ResolutionSuperseded, "run r resumed", false)
	assert.Equal(t, domain.StatusInProgress, storetest.Get(t, st, esc.ID).Status)
	comments := storetest.Comments(t, st, esc.ID)
	require.Len(t, comments, 1)
	assert.Equal(t, "run r resumed. Left open because human-1 holds it; close it when done.", comments[0].Body)

	svc.CloseDerived(ctx, stale, runservice.ResolutionSuperseded, "run r resumed", true)
	assert.Equal(t, domain.StatusClosed, storetest.Get(t, st, esc.ID).Status)
}

func TestSweepRunsReads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc, _, rc := newRunService(t)
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		Workflows: map[string]config.Workflow{"w": {
			Vars: []string{"n"},
			Steps: []config.Step{
				{ID: "a", Pool: "dev", Title: "A {{.n}}", Prompt: "a"},
				{ID: "b", Pool: "dev", Title: "B {{.n}}", Prompt: "b", Needs: []string{"a"}},
			},
		}},
	}
	admin := runservice.Scope{Admin: true, Actor: "admin", Project: "js"}
	for i := range 33 {
		_, err := svc.StartRun(ctx, cfg, admin, rpc.RunStartParams{
			Project: "js", Workflow: "w", Vars: map[string]string{"n": strconv.Itoa(i)}, Key: "k" + strconv.Itoa(i),
		}, nil)
		require.NoError(t, err)
	}
	rc.Reset()
	svc.SweepRuns(ctx, cfg)
	assert.Equal(t, 2, rc.Children, "33 runs use two bounded child snapshots")
	assert.Zero(t, rc.Gets, "idle runs do not need to be re-read")
}

func TestSweepRunsRepairsMissedCompletion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	svc, st, _ := newRunService(t)
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		Workflows:      map[string]config.Workflow{"w": {Steps: []config.Step{{ID: "a", Pool: "dev", Title: "A", Prompt: "a"}}}},
	}
	admin := runservice.Scope{Admin: true, Actor: "admin", Project: "js"}
	for _, key := range []string{"ready", "idle"} {
		_, err := svc.StartRun(ctx, cfg, admin, rpc.RunStartParams{Project: "js", Workflow: "w", Key: key}, nil)
		require.NoError(t, err)
	}
	ready, err := store.FindOne(ctx, st, store.Filter{Kind: domain.KindRun, Key: "ready"})
	require.NoError(t, err)
	idle, err := store.FindOne(ctx, st, store.Filter{Kind: domain.KindRun, Key: "idle"})
	require.NoError(t, err)
	steps, err := store.Children(ctx, st, ready.ID)
	require.NoError(t, err)
	require.Len(t, steps, 1)
	storetest.Close(t, st, steps[0].ID, "done")

	svc.SweepRuns(ctx, cfg)
	ready = storetest.Get(t, st, ready.ID)
	assert.Equal(t, domain.StatusClosed, ready.Status)
	assert.Equal(t, "done", ready.Resolution)
	assert.Equal(t, domain.StatusOpen, storetest.Get(t, st, idle.ID).Status)
	f, err := domain.DecodeFields[domain.RunFields](ready)
	require.NoError(t, err)
	assert.Equal(t, domain.RunDone, f.State)
}
