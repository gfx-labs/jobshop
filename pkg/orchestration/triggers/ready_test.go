package triggers

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

func intp(n int) *int { return &n }

func planTickets(t *testing.T, h *stubHost) []domain.Ticket {
	t.Helper()
	ts, err := h.st.List(t.Context(), store.Filter{MetaPack: Pack, MetaKey: "name", MetaValue: "replan"})
	require.NoError(t, err)
	return ts
}

// replanLike is a trigger shaped like the pack's replan: ready_below 1 on
// dev, a cooldown that backs off while nothing changes.
func replanLike() config.Trigger {
	return config.Trigger{
		Ticket:      &config.TriggerTicket{Title: "Plan next step", Pool: "plan"},
		Cooldown:    "10m",
		CooldownMax: "2h",
		When:        config.TriggerWhen{Pool: "dev", ReadyBelow: intp(1)},
	}
}

// TestReadyBelowReadsOnlyWhatItNeeds (#1558): in a tick, ready_below: 1
// asks the store for one ready ticket, not a page of 500, and the answer
// is the same as with the full list.
func TestReadyBelowReadsOnlyWhatItNeeds(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		when  config.TriggerWhen
		ready int
		limit int
		holds bool
	}{
		"below one, work ready":     {config.TriggerWhen{Pool: "dev", ReadyBelow: intp(1)}, 3, 1, false},
		"below one, none ready":     {config.TriggerWhen{Pool: "dev", ReadyBelow: intp(1)}, 0, 1, true},
		"below three, two ready":    {config.TriggerWhen{Pool: "dev", ReadyBelow: intp(3)}, 2, 3, true},
		"below three, many ready":   {config.TriggerWhen{Pool: "dev", ReadyBelow: intp(3)}, 5, 3, false},
		"above one, one ready":      {config.TriggerWhen{Pool: "dev", ReadyAbove: intp(1)}, 1, 2, false},
		"above one, three ready":    {config.TriggerWhen{Pool: "dev", ReadyAbove: intp(1)}, 3, 2, true},
		"label reads the full page": {config.TriggerWhen{Pool: "dev", Label: "x", ReadyBelow: intp(1)}, 2, store.DefaultLimit, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := &config.Config{Triggers: map[string]config.Trigger{"t": {Ticket: &config.TriggerTicket{Title: "t", Pool: "plan"}, When: tc.when}}}
			e, h := newTestHarness(t, cfg)
			for range tc.ready {
				storetest.CreateTicket(t, h.st, store.NewTicket{Title: "w", Pool: "dev"})
			}
			spy := &listSpy{Store: h.st}
			h.st = spy
			st, err := e.Eval(withReads(t.Context(), spy), h.cfg, "t", cfg.Triggers["t"])
			require.NoError(t, err)
			assert.Equal(t, tc.holds, st.Holds, st.Why)
			var ready []store.Filter
			for _, f := range spy.lists {
				if f.Ready {
					ready = append(ready, f)
				}
			}
			require.Len(t, ready, 1)
			assert.Equal(t, tc.limit, ready[0].Limit)
		})
	}
}

// TestBackoffSkippedWhenReadyHolds (#1558): inside the backoff window
// (past the plain cooldown, before the cap) a tick used to list the
// trigger's past tickets and the changes in each of their windows on every
// pass, even with dev work ready and so nothing to fire. The counts are
// checked first now: one ready read, none of the backoff reads. When
// nothing is ready the backoff still decides.
func TestBackoffSkippedWhenReadyHolds(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T, ready bool) (*Engine, *stubHost, *listSpy) {
		cfg := &config.Config{Triggers: map[string]config.Trigger{"replan": replanLike()}}
		e, h := newTestHarness(t, cfg)
		task := storetest.CreateTicket(t, h.st, store.NewTicket{
			Title: "Plan next step", Pool: "plan",
			Meta: json.RawMessage(`{"trigger":{"name":"replan"}}`),
		})
		h.clk.Advance(time.Minute)
		closed := storetest.Close(t, h.st, task.ID, "done")
		if ready {
			storetest.CreateTicket(t, h.st, store.NewTicket{Title: "work", Pool: "dev"})
		}
		// Past the 10m cooldown, inside the 2h cap.
		h.clk.Set(closed.ClosedAt.Add(11 * time.Minute))
		spy := &listSpy{Store: h.st}
		h.st = spy
		return e, h, spy
	}
	backoff := func(spy *listSpy) (n int) {
		for _, f := range spy.lists {
			if f.Created != nil || f.Limit == maxPasses || f.Limit == changeLimit {
				n++
			}
		}
		return n
	}

	t.Run("ready work", func(t *testing.T) {
		t.Parallel()
		e, h, spy := setup(t, true)
		e.Run(t.Context(), h.cfg)
		assert.Zero(t, backoff(spy), "no backoff reads: %v", spy.lists)
		assert.Len(t, spy.lists, 3, "open tickets, newest ticket, one ready read")
		assert.Len(t, planTickets(t, h), 1, "nothing filed")
	})
	t.Run("nothing ready", func(t *testing.T) {
		t.Parallel()
		e, h, spy := setup(t, false)
		e.Run(t.Context(), h.cfg)
		assert.Positive(t, backoff(spy), "the backoff decides when the counts hold")
		// One idle pass doubles the wait to 20m: held at 11m.
		assert.Len(t, planTickets(t, h), 1, "20m backoff still holds the trigger")
	})
}
