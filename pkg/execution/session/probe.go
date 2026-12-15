package session

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/trace"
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

// DefaultShellProbe is what an agent's tool shell needs to work a ticket
// (JOB-67): the jobshop CLI, gh and git, a shell, and the core utils agent
// commands use (`$(dirname $(which go))` emptied PATH in #780).
var DefaultShellProbe = []string{"jobshop", "gh", "git", "sh", "env", "dirname", "which", "awk"}

// ProbeShell checks the env an agent's tool shell inherits (the
// controller's, overridden by the spec env) before a host is spawned:
// JOBSHOP_SESSION set and every command in want on its PATH. A miss is a
// permanent spawn error naming what is missing, so the pool is
// quarantined instead of sessions starting into "command not found" and
// burning step attempts (#780). Sandboxed agents resolve commands inside
// the sandbox, so they are not probed here.
func ProbeShell(spec host.Spec, inherited, want []string) error {
	if len(want) == 0 || spec.Sandbox != nil {
		return nil
	}
	env := map[string]string{}
	for _, kv := range slices.Concat(inherited, spec.Env) {
		k, v, _ := strings.Cut(kv, "=")
		env[k] = v
	}
	var missing []string
	if env["JOBSHOP_SESSION"] == "" {
		missing = append(missing, "$JOBSHOP_SESSION")
	}
	path := []string{"PATH=" + env["PATH"]}
	for _, c := range want {
		if trace.LookCommand(c, path) != nil {
			missing = append(missing, c)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return host.Permanentf("agent shell probe: missing %s on the agent PATH", strings.Join(missing, ", "))
}
