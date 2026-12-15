// Package outage tracks identity failures and the pools they pause.
package outage

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Host outages (JOB-194). When an identity cannot get credentials (the
// token command fails, GitHub or Linear answers 401, 403 or 5xx, the
// endpoint is unreachable) the fault is the host's, not the work's. The
// controller then pauses the pools that use the identity, like a rate
// limit backoff: they claim nothing and scale up nothing, a step released
// or closed failed meanwhile counts no attempt, and no escalation is
// filed. A probe on the controller's clock mints a token again and lifts
// the pause when it works; the steps then run with no undefer.

// Incident is one identity that cannot get credentials.
type Incident struct {
	Pools     []string // pools paused by it, chat pools excluded
	reason    string   // the first error, one line
	Last      string   // the latest probe or mint error, one line
	Since     time.Time
	nextProbe time.Time
}

// Tracker owns active outages and their probe deadlines.
type Tracker struct {
	mu         sync.Mutex
	byIdentity map[string]*Incident
}

// Line is err as one short line.
func Line(err error) string {
	s, _, _ := strings.Cut(strings.TrimSpace(err.Error()), "\n")
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

// Pools lists the ticket pools whose sessions may act as identity
// name: through the pool's own identities or its project's. A chat pool
// is left out, so the operator can still talk to a controller whose
// credentials are broken.
func Pools(cfg *config.Config, name string) []string {
	var out []string
	for pn, p := range cfg.Pools {
		if p.Chat() {
			continue
		}
		proj := cmp.Or(p.Project, cfg.DefaultProject)
		if slices.Contains(p.Identities, name) || slices.Contains(cfg.Projects[proj].Identities, name) {
			out = append(out, pn)
		}
	}
	slices.Sort(out)
	return out
}

// Record records an error and reports whether this outage is new.
func (c *Tracker) Record(name, line string, pools []string, now time.Time, interval time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byIdentity == nil {
		c.byIdentity = map[string]*Incident{}
	}
	o, ok := c.byIdentity[name]
	if !ok {
		o = &Incident{Since: now, reason: line, nextProbe: now.Add(interval)}
		c.byIdentity[name] = o
	}
	o.Pools, o.Last = slices.Clone(pools), line
	return !ok
}

// Paused reports whether pool is paused by a host outage.
func (c *Tracker) Paused(pool string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, o := range c.byIdentity {
		if slices.Contains(o.Pools, pool) {
			return true
		}
	}
	return false
}

// Hold reports whether a step of t's pool is held up by a host
// outage, and why. A failed close or a plain release of such a step is
// not an attempt of the step's own: the caller hands it back uncounted.
func (c *Tracker) Hold(t domain.Ticket) (string, bool) {
	if t.Kind != domain.KindStep || t.Pool == "" {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, name := range slices.Sorted(maps.Keys(c.byIdentity)) {
		if o := c.byIdentity[name]; slices.Contains(o.Pools, t.Pool) {
			return fmt.Sprintf("identity %s: %s", name, o.reason), true
		}
	}
	return "", false
}

// Due lists identities due for probing in name order.
func (c *Tracker) Due(now time.Time) []string {
	c.mu.Lock()
	var due []string
	for name, o := range c.byIdentity {
		if !now.Before(o.nextProbe) {
			due = append(due, name)
		}
	}
	c.mu.Unlock()
	slices.Sort(due)
	return due
}

// Complete applies a probe result and returns the incident for logging.
func (c *Tracker) Complete(name string, err error, now time.Time, interval time.Duration) (Incident, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	o := c.byIdentity[name]
	if o == nil {
		return Incident{}, false
	}
	if err != nil {
		o.Last = Line(err)
		o.nextProbe = now.Add(interval)
	} else {
		delete(c.byIdentity, name)
	}
	result := *o
	result.Pools = slices.Clone(o.Pools)
	return result, true
}

// ProbeNow makes the identity's probe due on the next pass.
func (c *Tracker) ProbeNow(name string, now time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	o, ok := c.byIdentity[name]
	if !ok {
		return fmt.Errorf("%w: no host outage for identity %q", domain.ErrConflict, name)
	}
	o.nextProbe = now
	return nil
}

// Clear lifts the pause on pool, or on every pool when pool is "".
// An outage left with no pools is over.
func (c *Tracker) Clear(pool string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for name, o := range c.byIdentity {
		if pool == "" {
			delete(c.byIdentity, name)
			continue
		}
		o.Pools = slices.DeleteFunc(o.Pools, func(p string) bool { return p == pool })
		if len(o.Pools) == 0 {
			delete(c.byIdentity, name)
		}
	}
}

// Status lists the paused pools for pool list.
func (c *Tracker) Status() map[string]rpc.PoolOutage {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.byIdentity) == 0 {
		return nil
	}
	out := map[string]rpc.PoolOutage{}
	for _, name := range slices.Sorted(maps.Keys(c.byIdentity)) {
		o := c.byIdentity[name]
		for _, p := range o.Pools {
			if _, dup := out[p]; !dup {
				out[p] = rpc.PoolOutage{Identity: name, Reason: o.Last, Since: o.Since, NextProbe: o.nextProbe}
			}
		}
	}
	return out
}

// Health is the attention rows' view: one per identity,
// however many pools and steps it holds up.
func (c *Tracker) Health() []attention.Outage {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []attention.Outage
	for _, name := range slices.Sorted(maps.Keys(c.byIdentity)) {
		o := c.byIdentity[name]
		out = append(out, attention.Outage{Identity: name, Pools: slices.Clone(o.Pools), Why: o.Last, Since: o.Since})
	}
	return out
}
