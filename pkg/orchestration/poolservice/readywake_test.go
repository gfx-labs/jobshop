package poolservice_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/poolservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

func TestNoteChangeWakes(t *testing.T) {
	t.Parallel()
	newSvc := func() (*poolservice.Service, *scaleplan.Scheduler) {
		sched := &scaleplan.Scheduler{}
		svc := poolservice.New(poolservice.Deps{
			Scheduler: sched,
			Sessions:  poolservice.Sessions{RunnerPool: func(string) (string, bool) { return "", false }},
		}, nil)
		return svc, sched
	}

	open := domain.Ticket{Kind: domain.KindTask, Status: domain.StatusOpen, Pool: "dev"}
	for _, tc := range []struct {
		name string
		op   string
		t    domain.Ticket
		wake bool
	}{
		{"create", "create", open, true},
		{"release", "release", open, true},
		{"lease expired", "lease_expired", open, true},
		{"reopen", "reopen", open, true},
		{"update of open ticket", "update", open, true},
		{"label", "label_add", open, false},
		{"claim", "claim", domain.Ticket{Kind: domain.KindTask, Status: domain.StatusInProgress, Pool: "dev"}, false},
		{"open ticket with no pool", "create", domain.Ticket{Kind: domain.KindTask, Status: domain.StatusOpen}, false},
		{"session create", "create", domain.Ticket{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: "dev"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, sched := newSvc()
			ch := sched.ReadyChan("dev")
			svc.NoteChange(store.HistoryEntry{Op: tc.op}, &tc.t)
			select {
			case <-ch:
				assert.True(t, tc.wake, "woke")
			default:
				assert.False(t, tc.wake, "did not wake")
			}
		})
	}

	// A close can ready a dependent in any pool.
	svc, sched := newSvc()
	other := sched.ReadyChan("other")
	svc.NoteChange(store.HistoryEntry{Op: "close"}, &domain.Ticket{Kind: domain.KindTask, Status: domain.StatusClosed, Pool: "dev"})
	select {
	case <-other:
	default:
		t.Fatal("close did not wake other pool")
	}

	// A message to a pool wakes it.
	svc, sched = newSvc()
	ch := sched.ReadyChan("dev")
	svc.NoteChange(store.HistoryEntry{Op: "create"}, &domain.Ticket{Kind: domain.KindMessage, Fields: []byte(`{"to":"pool:dev"}`)})
	select {
	case <-ch:
	default:
		t.Fatal("pool message did not wake pool")
	}
}
