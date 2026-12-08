package control

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tickGaugeReads struct {
	store.Store
	ready, inProgress, needsHuman int
}

func (s *tickGaugeReads) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if f.Ready {
		s.ready++
	}
	if f.Status == domain.StatusInProgress {
		s.inProgress++
	}
	if f.Kind == domain.KindRun && f.State == domain.RunNeedsHuman {
		s.needsHuman++
	}
	return s.Store.List(ctx, f)
}

func TestTickGaugeReadsWithoutListener(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "enabled"
		}
		t.Run(name, func(t *testing.T) {
			c, _, _ := subController(t)
			c.metricsServing = enabled
			m, err := telemetry.NewMetrics()
			require.NoError(t, err)
			c.metrics = m
			t.Cleanup(func() { _ = m.Shutdown(context.Background()) })
			reads := &tickGaugeReads{Store: c.store}
			c.store = reads
			// A drained pass still heartbeats and sweeps runs, but does not
			// read ready work for scale decisions. Any ready read is a gauge.
			c.drain = true
			cfg := c.config()
			c.supervise(t.Context(), cfg, time.Minute)
			c.sweepRuns(t.Context(), cfg)
			assert.Equal(t, 1, reads.inProgress, "lease sweep input unchanged")
			rec := httptest.NewRecorder()
			m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if enabled {
				assert.Equal(t, len(cfg.Pools), reads.ready)
				assert.Equal(t, 2, reads.needsHuman, "sweep and gauge both read")
				assert.Contains(t, rec.Body.String(), "jobshop_tickets_ready")
			} else {
				assert.Zero(t, reads.ready)
				assert.Equal(t, 1, reads.needsHuman, "sweep still reads needs-human runs")
				assert.NotContains(t, rec.Body.String(), "jobshop_tickets_ready")
			}
		})
	}
}
