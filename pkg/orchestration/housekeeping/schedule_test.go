package housekeeping_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/gfx-labs/jobshop/pkg/orchestration/housekeeping"
)

func TestConcurrentPasses(t *testing.T) {
	t.Parallel()
	var schedule housekeeping.Schedule
	var passes, inbox, keys int
	var wg sync.WaitGroup
	start := make(chan struct{})
	now := time.Unix(0, 0)
	for range 8 {
		wg.Go(func() {
			<-start
			schedule.Run(t.Context(), func() {
				passes++
				if schedule.InboxDue(now) {
					inbox++
				}
				if schedule.WriteKeysDue(now) {
					keys++
				}
			})
		})
	}
	close(start)
	wg.Wait()
	assert.Equal(t, 8, passes, "passes serialize rather than being dropped")
	assert.Equal(t, 1, inbox)
	assert.Equal(t, 1, keys)
}
