package sandbox

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/cgroup"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// Cgroups owns one controller's delegation across config reloads. Setup
// runs on first need, never for the systemd driver or an unlimited host.
type Cgroups struct {
	Setup func() Delegation
	Log   *slog.Logger

	once       sync.Once
	delegation atomic.Pointer[Delegation] // stats read it without triggering setup
	hostsMoved atomic.Bool
}

func (g *Cgroups) ensure() *Delegation {
	g.once.Do(func() {
		d := g.Setup()
		g.delegation.Store(&d)
		if d.Err != nil {
			g.Log.Warn("isolation limits unavailable", "err", d.Err)
		} else {
			g.Log.Info("isolation: sessions cgroup ready", "path", d.Sessions)
		}
	})
	return g.delegation.Load()
}

// Start moves the controller into its leaf before any session spawns
// when a pool sets limits or limits.cgroup asks for the split (#388).
func (g *Cgroups) Start(cfg *config.Config) {
	if cfg.Limits.Systemd() {
		return
	}
	if cfg.Limits.Cgroup != nil {
		g.Tune(cfg.Limits)
		return
	}
	for name := range cfg.Pools {
		if cfg.IsolationFor(name).Limits != nil {
			g.ensure()
			return
		}
	}
}

// Tune applies the weights and cap at start and on reload. Move surviving
// hosts only on the first split, before later controller children appear.
func (g *Cgroups) Tune(l config.Limits) {
	if l.Cgroup == nil || l.Systemd() {
		return // systemd uses slice and unit properties
	}
	d := g.ensure()
	if d.Err != nil {
		return
	}
	if err := TuneAt(filepath.Dir(d.Sessions), *l.Cgroup); err != nil {
		g.Log.Warn("isolation: sessions cgroup tuning not applied", "err", err)
	}
	if g.hostsMoved.CompareAndSwap(false, true) {
		MoveHosts(*d, os.Getpid())
	}
}

// HostPlacement is where a new session host starts. A systemd scope
// leaves the controller's unit empty on restart (#992). With cgroupfs
// the host stays in the controller's cgroup unless the split is enabled
// and available (JOB-91).
type HostPlacement struct {
	Systemd bool
	Slice   string
	Cgroup  string
}

func (g *Cgroups) HostPlacement(l config.Limits) HostPlacement {
	if l.Systemd() {
		return HostPlacement{Systemd: true, Slice: l.Slice()}
	}
	if l.Cgroup != nil {
		return HostPlacement{Cgroup: g.ensure().Hosts}
	}
	return HostPlacement{}
}

// AgentSlice reports the scope placement for the spec and its env hash.
// With systemd the split gives even unlimited agents a scope (#944).
func AgentSlice(l config.Limits, limits *config.CgroupLimits) string {
	if l.Systemd() && (limits != nil || l.Cgroup != nil) {
		return l.Slice()
	}
	return ""
}

// Pool returns the agent cgroup for pool, or nil for no placement.
func (g *Cgroups) Pool(cfg *config.Config, pool string) (*cgroup.Cgroup, error) {
	l := cfg.IsolationFor(pool).Limits
	slice := AgentSlice(cfg.Limits, l)
	if l == nil {
		if slice != "" {
			return &cgroup.Cgroup{Driver: cgroup.DriverSystemd, Parent: slice}, nil
		}
		return nil, nil
	}
	parent := slice
	if slice == "" {
		d := g.ensure()
		if d.Err != nil {
			return nil, fmt.Errorf("isolation limits: no delegated cgroup: %w", d.Err)
		}
		parent = d.Sessions
	}
	hc, err := For(*l, parent)
	if err != nil {
		return nil, fmt.Errorf("isolation limits: %w", err)
	}
	if slice != "" {
		hc.Driver = cgroup.DriverSystemd
	}
	return hc, nil
}

// SessionCgroupDir resolves a live agent's cgroup. A systemd scope name
// includes a pid, so only the host's isolation record can identify it.
func SessionCgroupDir(root config.Root, id, driver, parent string) string {
	if driver != cgroup.DriverSystemd {
		if parent == "" {
			return ""
		}
		return filepath.Join(parent, id)
	}
	iso, ok, err := host.ReadIsolation(root.SessionDir(id))
	if !ok || err != nil || iso.Cgroup == nil {
		return ""
	}
	return iso.Cgroup.Dir
}

// PoolStats sums live agent usage without setting up a delegation just
// for metrics. Report zero for missing sessions, but skip unlimited pools.
func (g *Cgroups) PoolStats(cfg *config.Config, root config.Root, pool string, ids []string) (Stats, bool) {
	var sum Stats
	var parent string
	if !cfg.Limits.Systemd() {
		d := g.delegation.Load()
		if d == nil || d.Sessions == "" {
			return sum, false
		}
		parent = d.Sessions
	}
	if cfg.IsolationFor(pool).Limits == nil {
		return sum, false
	}
	for _, id := range ids {
		dir := SessionCgroupDir(root, id, cfg.Limits.CgroupDriver, parent)
		if dir == "" {
			continue
		}
		s := ReadStats(dir)
		sum.Memory += s.Memory
		sum.CPUUsec += s.CPUUsec
		sum.OOMKills += s.OOMKills
	}
	return sum, true
}
