package sessionrun_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type parkedReadCounter struct {
	store.Store
	batch, point int
	batchErr     bool
}

func (s *parkedReadCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if f.Ready && len(f.Holders) != 0 {
		s.batch++
		if s.batchErr {
			return nil, errors.New("batch unavailable")
		}
	}
	if f.Ready && f.Holder != "" {
		s.point++
	}
	return s.Store.List(ctx, f)
}

func TestReadyParkedBatchesKeepFirstMatch(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, clk := sqlitetest.Open(t)
	var parked []scaleplan.Parked
	for i := range 33 {
		parked = append(parked, scaleplan.Parked{ID: "p" + strconv.Itoa(i)})
	}
	mk := func(holder string, priority int, delay time.Duration) domain.Ticket {
		clk.Advance(time.Second)
		ticket, err := store.Create(ctx, st, "controller", store.NewTicket{
			Project: "js", Kind: domain.KindTask, Title: "test", Pool: "dev",
			Holder: holder, Priority: &priority, DeferUntil: clk.Now().Add(delay),
		})
		require.NoError(t, err)
		return ticket
	}
	mk("p0", 4, 0)
	mk("p0", 1, time.Hour) // ineligible despite its priority
	top := mk("p0", 2, 0)
	last := mk("p32", 3, 0)
	mk("", 1, 0) // an unassigned ready ticket is not a resume candidate

	s := &parkedReadCounter{Store: st}
	want := []scaleplan.ReadyParked{{Parked: parked[0], Since: top.UpdatedAt.UnixNano()}, {Parked: parked[32], Since: last.UpdatedAt.UnixNano()}}
	assert.Equal(t, want, sessionrun.ReadyParked(ctx, s.List, "js", parked))
	assert.Equal(t, 1, s.batch)
	assert.Equal(t, 1, s.point)

	s.batchErr, s.batch, s.point = true, 0, 0
	assert.Equal(t, want, sessionrun.ReadyParked(ctx, s.List, "js", parked))
	assert.Equal(t, 1, s.batch)
	assert.Equal(t, 33, s.point)
}
