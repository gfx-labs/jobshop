package linearsvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

type intakeSignalHost struct {
	Host
	now     time.Time
	issues  []linear.Summary
	pending bool
	busy    bool
	polls   int
	reads   int
}

func (h *intakeSignalHost) Now() time.Time { return h.now }

func (h *intakeSignalHost) OffTick(context.Context, string, string, time.Duration, func(context.Context) (any, error)) (any, bool, error) {
	h.polls++
	return h.issues, h.pending, nil
}

func (h *intakeSignalHost) List(_ context.Context, f store.Filter) ([]domain.Ticket, error) {
	h.reads++
	if h.busy && f.Status == domain.StatusInProgress {
		return []domain.Ticket{{Meta: []byte(`{"linear":{"issue":"APP-1"}}`)}}, nil
	}
	return nil, nil
}

func TestSignalSkipsOpenRunReadsWithoutIssues(t *testing.T) {
	t.Parallel()
	h := &intakeSignalHost{now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), pending: true}
	s := New(h)
	sig := config.ScanSignal{Team: "APP", Poll: "5m"}
	check := func(wantPending bool, wantPolls, wantReads int, want []Finding) {
		t.Helper()
		found, pending, err := s.Signal(t.Context(), &config.Config{}, sig)
		require.NoError(t, err)
		assert.Equal(t, want, found)
		assert.Equal(t, wantPending, pending)
		assert.Equal(t, wantPolls, h.polls)
		assert.Equal(t, wantReads, h.reads)
	}
	check(true, 1, 0, nil)
	h.pending = false
	check(false, 2, 0, nil) // fresh empty result
	check(false, 2, 0, nil) // same empty result from cache
	h.now = h.now.Add(5 * time.Minute)
	h.issues = []linear.Summary{{Identifier: "APP-1", Title: "Test", State: linear.State{Name: "Todo"}}}
	h.busy = true
	check(false, 3, 2, nil)
	h.busy = false
	check(false, 3, 4, []Finding{{Subject: "APP-1", Detail: "Todo, no run: Test"}})
}

func TestIntakeMatch(t *testing.T) {
	t.Parallel()
	is := linear.Summary{State: linear.State{Name: "Todo", Type: "unstarted"}, Labels: []string{"Agent", "x"}}
	assert.True(t, intakeMatch(is, nil, nil, nil))
	assert.True(t, intakeMatch(is, []string{"todo"}, []string{"agent"}, nil))
	assert.False(t, intakeMatch(is, []string{"Backlog"}, nil, nil))
	assert.False(t, intakeMatch(is, nil, []string{"bug"}, nil))
	assert.False(t, intakeMatch(is, nil, nil, []string{"X"}))
	is.State.Type = "canceled"
	assert.False(t, intakeMatch(is, nil, nil, nil))

	// JOB-4: target and proposed parents never start a run.
	skip := []string{"Blocked", "target", "proposed"}
	for _, l := range []string{"target", "Proposed"} {
		p := linear.Summary{State: linear.State{Name: "Todo", Type: "unstarted"}, Labels: []string{"repo", l}}
		assert.False(t, intakeMatch(p, []string{"Todo"}, nil, skip), l)
	}
	sub := linear.Summary{State: linear.State{Name: "Todo", Type: "unstarted"}, Labels: []string{"repo"}}
	assert.True(t, intakeMatch(sub, []string{"Todo"}, nil, skip), "a target's sub-issue is taken")
}
