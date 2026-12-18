package control

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/sandbox"
	"github.com/gfx-labs/acphost/pkg/userns"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	execsandbox "github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Per-pool isolation (#388): a pool with isolation.user runs its agents
// as a mapped host uid/gid, one with isolation.limits in its own cgroup
// v2 with limits, and sandbox.network pasta gives a filtered network.
// acphost does the work and pkg/execution/sandbox holds the mechanics;
// this file reads the pool's config and builds the spec. With no
// isolation config nothing here runs.

// applyIsolation sets spec.User and spec.Cgroup for pool. A pool with
// limits on a host without a delegated cgroup gets a permanent error, so
// the spawn quarantines that pool with one escalation (#146).
func (c *Controller) applyIsolation(spec *host.Spec, pool string) error {
	cfg := c.config()
	iso := cfg.IsolationFor(pool)
	if u := iso.User; u != nil {
		hu, err := execsandbox.UserFor(*u)
		if err != nil {
			return host.Permanentf("%w", err)
		}
		spec.User = hu
	}
	hc, err := c.cgroups.Pool(cfg, pool)
	if err != nil {
		return host.Permanentf("%w", err)
	}
	spec.Cgroup = hc
	return nil
}

// isolationKey is what of the isolation config feeds EnvHash, so a reload
// that changes it respawns idle sessions. Empty without isolation.
func (c *Controller) isolationKey(pool string) []string {
	cfg := c.config()
	iso := cfg.IsolationFor(pool)
	var key []string
	if u := iso.User; u != nil {
		key = append(key, fmt.Sprintf("JOBSHOP_ISOLATION_USER=%d:%d>%d:%d groups=%s per_session=%d", u.UID, u.GIDOrUID(), u.MapUID, u.MapGID, strings.Join(u.Groups, ","), u.Slots()))
	}
	if l := iso.Limits; l != nil {
		key = append(key, fmt.Sprintf("JOBSHOP_ISOLATION_LIMITS=cpu=%s mem=%s high=%s swap=%s pids=%d", l.CPU, l.Memory, l.MemoryHigh, l.Swap, l.Pids))
	}
	// A driver change moves idle agents to the new kind of cgroup. The
	// cgroupfs default adds nothing, so existing hashes stay.
	if slice := execsandbox.AgentSlice(cfg.Limits, iso.Limits); slice != "" {
		key = append(key, "JOBSHOP_ISOLATION_SCOPE="+slice)
	}
	return key
}

// recordCgroupMetrics sums the live session cgroups per pool. Called each
// tick; a no-op without a sessions cgroup.
func (c *Controller) recordCgroupMetrics(ctx context.Context, cfg *config.Config, pools map[string][]string) {
	if c.metrics == nil {
		return
	}
	for pool, ids := range pools {
		sum, ok := c.cgroups.PoolStats(cfg, c.sessionScope, pool, ids)
		if !ok {
			continue
		}
		attrs := metric.WithAttributes(telemetry.AttrPool.String(pool))
		c.metrics.CgroupMemory.Record(ctx, sum.Memory, attrs)
		c.metrics.CgroupCPU.Record(ctx, sum.CPUUsec, attrs)
		c.metrics.CgroupOOMKills.Record(ctx, sum.OOMKills, attrs)
	}
}

func (c *Controller) preflightFn() func(host.Spec, ...host.PreflightOption) (host.PreflightReport, error) {
	if c.opt.Preflight != nil {
		return c.opt.Preflight
	}
	return host.Preflight
}

// preflightSpec is what pool's sessions ask the host for, enough for
// host.Preflight (#728): the sandbox network, the mapped user and the
// cgroup limits. Nil when the pool uses none of them.
func (c *Controller) preflightSpec(cfg *config.Config, pool string) (host.Spec, bool) {
	var s host.Spec
	if sb := cfg.SandboxFor(pool); sb.Backend == config.SandboxBubblewrap {
		// Deny makes Preflight check nft; DNS and ResolvConf are what
		// its sandbox.dns check sets up (acphost v0.9.0).
		s.Sandbox = &sandbox.Sandbox{Network: sb.Network, Deny: sb.Deny}
		if sb.DNS != nil {
			s.Sandbox.DNS = &sandbox.DNS{Forward: sb.DNS.Forward, Host: sb.DNS.Host}
		}
		if sb.ResolvConf != "" {
			s.Sandbox.ResolvConf = execsandbox.ExpandHome(sb.ResolvConf)
		}
	}
	iso := cfg.IsolationFor(pool)
	if u := iso.User; u != nil {
		hu := &userns.User{UID: u.UID, GID: u.GIDOrUID(), MapUID: u.MapUID, MapGID: u.MapGID, MapCount: u.Slots()}
		for _, g := range u.Groups {
			if gid, err := config.LookupGroup(g); err == nil {
				hu.Groups = append(hu.Groups, gid)
			}
		}
		s.User = hu
	}
	// With cgroupfs the parent is the sessions cgroup the controller set
	// up, and a setup failure is reported at spawn (applyIsolation). With
	// systemd Preflight checks the slice name and the manager (#944).
	if hc, err := c.cgroups.Pool(cfg, pool); err == nil {
		s.Cgroup = hc
	}
	return s, s.Sandbox != nil || s.User != nil || s.Cgroup != nil
}

// preflightParallel bounds the preflight checks run at once. A dns_check
// spawns pasta and can take seconds.
const preflightParallel = 8

// preflightResult is one distinct check's report.
type preflightResult struct {
	rep host.PreflightReport
	err error
}

// preflightPools runs host.Preflight for every isolated pool at start and
// quarantines a pool whose host is missing something (#728). The
// escalation then names each failed check and its fix before any session
// spawns, instead of after the first spawn fails. Reload runs the checks
// on the new config before it swaps it in (JOB-104).
func (c *Controller) preflightPools(ctx context.Context) {
	for pool, reason := range c.preflightFailures(ctx, c.config()) {
		c.quarantinePool(ctx, pool, reason)
	}
}

// preflightFailures is the quarantine reason of each pool of cfg whose
// host fails its isolation preflight.
//
// Pools that ask for the same isolation share one check, and distinct
// checks run in parallel: one serial dns_check per pool took a 58-pool
// config past the CLI's reload deadline (JOB-102).
func (c *Controller) preflightFailures(ctx context.Context, cfg *config.Config) map[string]string {
	check := c.preflightFn()
	type job struct {
		spec  host.Spec
		dns   string
		pools []string // sharing this check, for its span
	}
	jobs := map[string]job{}
	keyOf := map[string]string{}
	for _, pool := range slices.Sorted(maps.Keys(cfg.Pools)) {
		spec, ok := c.preflightSpec(cfg, pool)
		if !ok {
			continue
		}
		dns := cfg.SandboxFor(pool).DNSCheck
		key, err := json.Marshal(struct {
			Sandbox, User, Cgroup any
			DNS                   string
		}{spec.Sandbox, spec.User, spec.Cgroup, dns})
		if err != nil {
			// Not expected: the spec is plain data. Check it alone.
			key = []byte("pool:" + pool)
		}
		keyOf[pool] = string(key)
		j := jobs[string(key)]
		j.spec, j.dns = spec, dns
		j.pools = append(j.pools, pool)
		jobs[string(key)] = j
	}
	results := make(map[string]preflightResult, len(jobs))
	var mu sync.Mutex
	var group errgroup.Group
	group.SetLimit(preflightParallel)
	for key, j := range jobs {
		group.Go(func() error {
			// One span per distinct check, naming the pools that share it.
			_, span := telemetry.StartSpan(ctx, "preflight", attribute.StringSlice("jobshop.pools", j.pools),
				attribute.Bool("jobshop.preflight.dns", j.dns != ""))
			var opts []host.PreflightOption
			if j.dns != "" {
				// Spawns pasta, so only here, once per start or reload.
				opts = append(opts, host.WithDNSCheck(j.dns))
			}
			rep, err := check(j.spec, opts...)
			spanErr := err
			if err == nil && !rep.OK() {
				failed := 0
				for _, ch := range rep.Checks {
					if !ch.OK {
						failed++
					}
				}
				spanErr = fmt.Errorf("%d isolation checks failed", failed)
			}
			telemetry.End(span, spanErr)
			mu.Lock()
			results[key] = preflightResult{rep: rep, err: err}
			mu.Unlock()
			return nil // Collect every pool failure, not just the first.
		})
	}
	_ = group.Wait()
	failed := map[string]string{}
	for _, pool := range slices.Sorted(maps.Keys(keyOf)) {
		res := results[keyOf[pool]]
		if res.err != nil {
			c.log.WarnContext(ctx, "isolation preflight", "pool", pool, "err", res.err)
			continue
		}
		if !res.rep.OK() {
			failed[pool] = "isolation preflight:\n" + res.rep.String()
		}
	}
	return failed
}

// sandboxFor computes the session's sandbox from config, or nil when the
// pool is not sandboxed. exe is the jobshop binary agents call. It may
// create configured rw dirs, so it runs on spawn and in the debug view,
// not for env staleness checks (execsandbox.Key covers those).
// home, when set, is the mapped user's home (JOB-19).
func (c *Controller) sandboxFor(t domain.Ticket, exe, cwd, home string) (*sandbox.Sandbox, error) {
	return c.poolSandbox(t.Pool, c.root.SessionDir(t.ID), exe, cwd, home)
}

// poolSandbox is pool's sandbox for a process whose own writable dir is
// own (a session dir, or a command step's dir) and which runs in cwd.
func (c *Controller) poolSandbox(pool, own, exe, cwd, home string) (*sandbox.Sandbox, error) {
	return execsandbox.BuildSandbox(c.config(), pool, own, exe, cwd, home)
}

func (c *Controller) sandboxInputs(t domain.Ticket, f domain.SessionFields) (host.Spec, string, string, error) {
	spec, exe, err := c.hostSpec(t, f)
	if err != nil {
		return host.Spec{}, "", "", err
	}
	home := ""
	if _, _, ok, _ := c.mappedUser(t.Pool, f.Slot); ok {
		home = c.mappedHomeDir(t.Pool, f.Slot)
	}
	return spec.Spec, exe, home, nil
}

func (c *Controller) sessionScope(id string) string {
	iso, ok, err := host.ReadIsolation(c.root.SessionDir(id))
	if !ok || err != nil || iso.Cgroup == nil {
		return ""
	}
	return iso.Cgroup.Dir
}

// sessionSandbox shows the sandbox a session's next spawn would get: the
// resolved mounts and the bwrap argv (#262).
func (c *Controller) sessionSandbox(ctx context.Context, sc scope, p rpc.SessionSandboxParams) (any, error) {
	if err := requireAdmin(sc, "session sandbox"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return rpc.SessionSandboxResult{}, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	if !sc.sees(t.Project) {
		return rpc.SessionSandboxResult{}, sc.notIn(t.Project)
	}
	if t.Kind != domain.KindSession {
		return rpc.SessionSandboxResult{}, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	spec, exe, home, err := c.sandboxInputs(t, f)
	if err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	if spec.Sandbox, err = c.sandboxFor(t, exe, spec.Dir, home); err != nil {
		return rpc.SessionSandboxResult{}, err
	}
	res := rpc.SessionSandboxResult{Session: t.ID, Pool: t.Pool, Sandbox: spec.Sandbox}
	if err := c.applyIsolation(&spec, t.Pool); err != nil {
		res.Error = err.Error()
	} else if u := c.config().IsolationFor(t.Pool).User; u != nil && u.Slots() > 0 {
		if err := execsandbox.ApplySlot(spec.User, *u, f.Slot); err != nil {
			res.Error = err.Error()
		}
	}
	res.Slot = f.Slot
	res.User, res.Cgroup = spec.User, spec.Cgroup
	if res.Cgroup != nil {
		res.CgroupPath = execsandbox.SessionCgroupDir(c.sessionScope, t.ID, res.Cgroup.Driver, res.Cgroup.Parent)
	}
	if spec.Sandbox != nil {
		argv, err := sandbox.Args(*spec.Sandbox, spec.Command, spec.Args, spec.Dir)
		if err != nil && res.Error == "" {
			res.Error = err.Error()
		}
		res.Argv = argv
	}
	return res, nil
}
