package session

import (
	"sync"
	"sync/atomic"
	"time"
)

// ParallelProbeMin is how many directories a walk must probe before it
// probes them from several goroutines. Each probe opens two files; on the
// first scan after a start (thousands of directories, cold inode cache)
// the opens wait on the disk, and overlapping them cuts the walk (#1354).
// A steady-state scan probes a few new directories, which stay in order.
const ParallelProbeMin = 64

// probeWorkers bounds the goroutines of one parallel probe.
const probeWorkers = 8

// ProbeHosts reports, for each id, whether its host runs and how long the
// probe took, in the order of ids.
func ProbeHosts(ids []string, dir func(string) string, aliveFn func(string) bool, now func() time.Time) (alive []bool, took []time.Duration) {
	alive, took = make([]bool, len(ids)), make([]time.Duration, len(ids))
	one := func(i int) {
		start := now()
		alive[i] = aliveFn(dir(ids[i]))
		took[i] = now().Sub(start)
	}
	if len(ids) < ParallelProbeMin {
		for i := range ids {
			one(i)
		}
		return alive, took
	}
	var wg sync.WaitGroup
	var next atomic.Int64
	for range probeWorkers {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= len(ids) {
					return
				}
				one(i)
			}
		})
	}
	wg.Wait()
	return alive, took
}
