package ticketstore

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// BusyTries bounds how often RetryTx reruns a transaction that lost a write
// race (a serialization failure, deadlock, or SQLITE_BUSY in Concurrent mode).
const BusyTries = 16

// RetryTx runs once up to BusyTries times while isBusy(err) holds, waiting
// with jitter between attempts (#527). If all attempts fail with a busy error,
// it wraps the error with domain.ErrConflict. onRetry, if non-nil, runs before
// each retry.
func RetryTx(ctx context.Context, isBusy func(error) bool, onRetry func(), once func() error) error {
	var err error
	for try := range BusyTries {
		if err = once(); !isBusy(err) {
			break
		}
		if onRetry != nil {
			onRetry()
		}
		// Rerunning at once lets the same writers collide again in
		// lockstep until the tries run out (#527); a random, growing
		// wait spreads them.
		if try < BusyTries-1 && !BusyWait(ctx, try) {
			break
		}
	}
	// A lost write race means the caller's read is stale, as with a
	// revision mismatch, and retrying is safe.
	if isBusy(err) {
		return fmt.Errorf("%w: %w", domain.ErrConflict, err)
	}
	return err
}

// BusyWait sleeps a random time up to 1ms<<try (capped at 64ms). It
// reports false if ctx ends first.
func BusyWait(ctx context.Context, try int) bool {
	d := time.Duration(rand.Int64N(int64(time.Millisecond << min(try, 6))))
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
