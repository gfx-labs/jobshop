package triggers

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// readCounter counts the store reads of an engine.
type readCounter struct {
	store.Store
	reads atomic.Int64
}

func (r *readCounter) Get(ctx context.Context, id string) (domain.Ticket, error) {
	r.reads.Add(1)
	return r.Store.Get(ctx, id)
}

func (r *readCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	r.reads.Add(1)
	return r.Store.List(ctx, f)
}

// TestRunReadsDoNotGrowWithTriggers (#1520): a tick in which every trigger
// is held by its own open ticket reads the store the same number of times
// for 3 triggers and for 30. Each trigger used to list its own open
// tickets and its newest one (151 reader waits in one run_triggers step).
func TestRunReadsDoNotGrowWithTriggers(t *testing.T) {
	t.Parallel()
	cases := map[string]func(i int) config.Trigger{
		"timer": func(int) config.Trigger {
			return config.Trigger{Ticket: &config.TriggerTicket{Title: "t", Pool: "dev"}, Cooldown: "1h", When: config.TriggerWhen{Cron: "* * * * *"}}
		},
		// One workflow: its tickets are read once for all the triggers.
		"scan": func(int) config.Trigger {
			return config.Trigger{
				When: config.TriggerWhen{Scan: []config.ScanSignal{
					{Signal: config.SignalNeedsHuman, After: "2h"}, {Signal: config.SignalStepIdle, After: "2h"},
				}},
				Run: &config.TriggerRun{Workflow: "check", Vars: map[string]string{"subject": "{{.subject}}"}},
			}
		},
	}
	for name, mk := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			reads := func(n int) int64 {
				cfg := &config.Config{Triggers: map[string]config.Trigger{}}
				for i := range n {
					cfg.Triggers[fmt.Sprintf("trg%02d", i)] = mk(i)
				}
				eng, h := newTestHarness(t, cfg)
				rc := &readCounter{Store: h.st}
				h.st = rc
				h.clk.Advance(time.Minute)
				eng.Run(t.Context(), h.cfg) // files each timer's ticket
				before := rc.reads.Load()
				eng.Run(t.Context(), h.cfg)
				return rc.reads.Load() - before
			}
			small, large := reads(3), reads(30)
			assert.Equal(t, small, large, "reads in one Run do not depend on the trigger count")
			require.Positive(t, small)
		})
	}
}
