package outage_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/outage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPoolsSkipsChatAndMatchesProjectOrPool(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		DefaultProject: "js",
		Projects: map[string]config.Project{
			"js":    {Identities: []string{"gh"}},
			"other": {},
		},
		Pools: map[string]config.Pool{
			"dev":  {},
			"qa":   {Project: "other", Identities: []string{"gh"}},
			"chat": {Type: config.PoolChat},
			"idle": {Project: "other"},
		},
	}
	assert.Equal(t, []string{"dev", "qa"}, outage.Pools(cfg, "gh"))
	assert.Empty(t, outage.Pools(cfg, "missing"))
}

func TestLineTrimsAndCaps(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "first line", outage.Line(errors.New("  first line\nsecond line")))
	long := errors.New(strings.Repeat("a", 350))
	assert.Len(t, outage.Line(long), 300)
}

func TestTrackerLifecycle(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	var tr outage.Tracker

	assert.Nil(t, tr.Status())
	assert.Empty(t, tr.Health())
	assert.False(t, tr.Paused("dev"))
	require.ErrorIs(t, tr.ProbeNow("gh", t0), domain.ErrConflict)

	assert.True(t, tr.Record("gh", "secret failed", []string{"dev", "qa"}, t0, time.Minute))
	assert.False(t, tr.Record("gh", "still failing", []string{"dev", "qa"}, t0.Add(10*time.Second), time.Minute))
	assert.True(t, tr.Paused("dev"))
	assert.False(t, tr.Paused("ops"))

	// Hold applies only to steps in a paused pool and reports the first error.
	why, held := tr.Hold(domain.Ticket{Kind: domain.KindStep, Pool: "dev"})
	assert.True(t, held)
	assert.Equal(t, "identity gh: secret failed", why)
	_, held = tr.Hold(domain.Ticket{Kind: domain.KindTask, Pool: "dev"})
	assert.False(t, held)
	_, held = tr.Hold(domain.Ticket{Kind: domain.KindStep, Pool: "ops"})
	assert.False(t, held)

	st := tr.Status()
	require.Contains(t, st, "dev")
	assert.Equal(t, "gh", st["dev"].Identity)
	assert.Equal(t, "still failing", st["dev"].Reason)
	assert.Equal(t, t0, st["dev"].Since)
	assert.Equal(t, t0.Add(time.Minute), st["dev"].NextProbe)

	health := tr.Health()
	require.Len(t, health, 1)
	assert.Equal(t, "gh", health[0].Identity)
	assert.Equal(t, []string{"dev", "qa"}, health[0].Pools)
	assert.Equal(t, "still failing", health[0].Why)

	// Not due until the probe interval passes or ProbeNow is called.
	assert.Empty(t, tr.Due(t0.Add(59*time.Second)))
	assert.Equal(t, []string{"gh"}, tr.Due(t0.Add(time.Minute)))
	require.NoError(t, tr.ProbeNow("gh", t0.Add(5*time.Second)))
	assert.Equal(t, []string{"gh"}, tr.Due(t0.Add(5*time.Second)))

	// Failed probe keeps the outage and advances the deadline.
	inc, ok := tr.Complete("gh", errors.New("401 unauthorized\ndetails"), t0.Add(time.Minute), 2*time.Minute)
	require.True(t, ok)
	assert.Equal(t, "401 unauthorized", inc.Last)
	assert.True(t, tr.Paused("dev"))
	assert.Empty(t, tr.Due(t0.Add(2*time.Minute)))
	assert.Equal(t, []string{"gh"}, tr.Due(t0.Add(3*time.Minute)))

	// Clearing one pool leaves the other paused; clearing the last ends the outage.
	tr.Clear("dev")
	assert.False(t, tr.Paused("dev"))
	assert.True(t, tr.Paused("qa"))

	inc, ok = tr.Complete("gh", nil, t0.Add(3*time.Minute), time.Minute)
	require.True(t, ok)
	assert.Equal(t, []string{"qa"}, inc.Pools)
	assert.False(t, tr.Paused("qa"))
	assert.Nil(t, tr.Status())
	_, ok = tr.Complete("gh", nil, t0.Add(4*time.Minute), time.Minute)
	assert.False(t, ok)

	// Clear("") drops all active outages.
	tr.Record("gh", "down", []string{"dev"}, t0, time.Minute)
	tr.Record("lin", "down", []string{"ops"}, t0, time.Minute)
	tr.Clear("")
	assert.Empty(t, tr.Health())
}
