package scaleplan_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
)

func TestConcurrentOverridesSurviveRestart(t *testing.T) {
	t.Parallel()
	var s, restarted scaleplan.Scheduler
	var writes []scaleplan.Overrides
	save := func(st scaleplan.Overrides) error {
		writes = append(writes, st)
		return nil
	}
	var wg sync.WaitGroup
	wg.Go(func() { assert.NoError(t, s.SetTarget("dev", new(2), save)) })
	wg.Go(func() {
		_, err := s.SetDrain("plan", true, save)
		assert.NoError(t, err)
	})
	wg.Wait()
	require.Len(t, writes, 2)
	assert.Equal(t, 1, len(writes[0].Targets)+len(writes[0].Drained), "the earlier save must remain independent")
	restarted.Restore(writes[1])
	assert.True(t, restarted.Drained("plan"))
	assert.Equal(t, new(2), restarted.View("dev").Target)
}

func TestOverridesKeepAutomaticHistory(t *testing.T) {
	t.Parallel()
	var s scaleplan.Scheduler
	var saved scaleplan.Overrides
	save := func(st scaleplan.Overrides) error { saved = st; return nil }
	p := config.Pool{MinSessions: 1, MaxSessions: 5, ScaleDownAfter: "10m"}
	now := time.Unix(0, 0)
	assert.Equal(t, 3, s.Recommend("dev", p, 0, 3, now), "adopted sessions seed the window")
	require.NoError(t, s.SetTarget("dev", new(8), save))
	assert.Equal(t, 5, s.Recommend("dev", p, 0, 3, now.Add(time.Minute)))
	assert.Equal(t, 5, s.WarmFloor("dev", p))
	_, err := s.SetDrain("", true, save)
	require.NoError(t, err)
	assert.Zero(t, s.Recommend("dev", p, 4, 3, now.Add(2*time.Minute)))
	assert.Zero(t, s.WarmFloor("dev", p))
	_, err = s.SetDrain("", false, save)
	require.NoError(t, err)
	assert.Equal(t, 8, saved.Targets["dev"], "draining must not erase or cap the saved target")
	require.NoError(t, s.SetTarget("dev", nil, save))
	assert.Equal(t, 3, s.Recommend("dev", p, 0, 0, now.Add(3*time.Minute)), "overrides must not seed new peaks")
	assert.Equal(t, 1, s.Recommend("dev", p, 0, 0, now.Add(10*time.Minute)))
}

func TestReloadKeepsCrashWindows(t *testing.T) {
	t.Parallel()
	var s scaleplan.Scheduler
	now := time.Unix(0, 0)
	for range scaleplan.PoolCrashLimit - 1 {
		s.RecordCrash("reload", now)
		s.RecordCrash("manual", now)
	}
	s.Quarantine("reload", "missing repo")
	s.Quarantine("failed", "preflight")
	s.Unquarantine("manual")
	assert.Equal(t, []string{"reload"}, s.ClearExcept(map[string]string{"failed": "preflight"}))
	assert.False(t, s.Paused("reload", now))
	assert.True(t, s.RecordCrash("reload", now))
	assert.False(t, s.RecordCrash("manual", now), "explicit unquarantine resets partial crash history")
	h := s.Health(now)
	delete(h.Quarantined, "failed") // pool.list filters its snapshot in place
	until := h.Paused["reload"].Until
	assert.True(t, s.Paused("reload", until.Add(-time.Second)))
	assert.False(t, s.Paused("reload", until))
	assert.True(t, s.Paused("failed", until), "permanent quarantine survives the pause deadline")
}

// TestReadyWake (JOB-197): a wake closes the channel every waiter of the
// pool holds, one taken after it is fresh, and another pool is left alone.
func TestReadyWake(t *testing.T) {
	t.Parallel()
	var s scaleplan.Scheduler
	a1, a2, b := s.ReadyChan("a"), s.ReadyChan("a"), s.ReadyChan("b")
	s.WakePool("a")
	for _, ch := range []<-chan struct{}{a1, a2} {
		select {
		case <-ch:
		default:
			t.Fatal("waiter of the woken pool did not wake")
		}
	}
	select {
	case <-b:
		t.Fatal("another pool woke")
	default:
	}
	select {
	case <-s.ReadyChan("a"):
		t.Fatal("a channel taken after the wake is already closed")
	default:
	}
	s.WakeAllPools()
	select {
	case <-b:
	default:
		t.Fatal("WakeAllPools left pool b asleep")
	}
}
