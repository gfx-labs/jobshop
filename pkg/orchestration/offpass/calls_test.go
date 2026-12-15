package offpass_test

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
)

func TestKeyHeldUntilTakenOrExpired(t *testing.T) {
	t.Parallel()
	var wg sync.WaitGroup
	clk := clock.NewFake(time.Time{})
	wakes := 0
	c := offpass.Calls{Start: wg.Go, Context: t.Context, Now: clk.Now, Wake: func() { wakes++ }}
	release := make(chan struct{})
	reset := func(context.Context) any { <-release; return nil }
	require.True(t, c.Go("slot", "provider", time.Minute, true, reset))
	assert.False(t, c.Go("slot", "provider", time.Minute, true, reset), "still running")
	close(release)
	wg.Wait()
	require.False(t, c.Go("slot", "provider", time.Minute, true, reset), "result unclaimed")
	v, ok := c.Take("slot")
	require.True(t, ok, "nil is a successful reset")
	assert.Nil(t, v)
	assert.Equal(t, 1, wakes)

	require.True(t, c.Go("slot", "provider", time.Minute, true, reset))
	wg.Wait()
	clk.Advance(11 * time.Minute)
	require.True(t, c.Go("other", "provider", time.Minute, true, reset))
	wg.Wait()
	_, ok = c.Take("slot")
	assert.False(t, ok, "a later completion retires abandoned results")
	_, ok = c.Take("other")
	assert.True(t, ok)
}

func TestDeadlineNotShutdown(t *testing.T) {
	t.Parallel()
	var wg sync.WaitGroup
	var log bytes.Buffer
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := offpass.Calls{
		Start:   wg.Go,
		Context: func() context.Context { return ctx },
		Log:     slog.New(slog.NewTextHandler(&log, nil)),
		Wake:    func() { t.Error("discarded results must not wake the pass") },
	}
	call := func(ctx context.Context) any { return ctx.Err() }
	const key = "rundir\x00run1"
	require.True(t, c.Go(key, "run_dir", 0, false, call))
	wg.Wait()
	assert.Contains(t, log.String(), `key="rundir run1"`)
	log.Reset()
	cancel()
	require.True(t, c.Go(key, "run_dir", time.Minute, false, call))
	wg.Wait()
	assert.Empty(t, log.String())
}
