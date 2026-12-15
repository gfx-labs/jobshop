package control

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/outage"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// outageProbeTimeout bounds one probe: a mint plus one GET.
const outageProbeTimeout = 45 * time.Second

// outageProbeKey is the off-pass call key of an identity's probe.
func outageProbeKey(name string) string { return "outage\x00" + name }

// noteIdentityError pauses the pools of identity name when err says the
// host cannot get credentials. Other errors (a refused target, a bad
// request) are the caller's and change nothing.
func (c *Controller) noteIdentityError(ctx context.Context, name string, err error) {
	if !identity.Outage(err) {
		return
	}
	pools := outage.Pools(c.config(), name)
	if len(pools) == 0 {
		return
	}
	line := outage.Line(err)
	now := c.now()
	if c.outages.Record(name, line, pools, now, c.opt.OutageProbe) {
		c.log.WarnContext(ctx, "host outage: pools paused", "identity", name, "pools", pools, "err", line)
	}
}

// releaseForOutage hands the step held under cl back to its pool now,
// counting no attempt, and says why on the ticket. how names what the
// agent did (closed failed, released).
func (c *Controller) releaseForOutage(ctx context.Context, cfg *config.Config, actor string, cl store.Claim, how, why string) (domain.Ticket, error) {
	t, err := c.store.Release(ctx, actor, cl.TicketID, &cl, store.Outcome{Reason: "host outage: " + why, Until: c.now()})
	if err != nil {
		return t, err
	}
	note := fmt.Sprintf("Step %s during a host outage (%s): handed back without counting a failed attempt. The pool starts no claims until credentials work again.", how, why)
	if _, err := store.AddComment(ctx, c.store, "controller", t.ID, note); err != nil {
		c.log.WarnContext(ctx, "outage comment", "ticket", t.ID, "err", err)
	}
	c.stepEvent(ctx, cfg, t)
	return t, nil
}

// probeOutages applies finished probes and starts the due ones off the
// pass. A successful probe lifts the pause; a failed one waits another
// OutageProbe.
func (c *Controller) probeOutages(ctx context.Context, cfg *config.Config) {
	for _, name := range c.outages.Due(c.now()) {
		key := outageProbeKey(name)
		calls := c.offCalls()
		if v, ok := calls.Take(key); ok {
			err, _ := v.(error)
			c.probed(ctx, name, err)
			continue
		}
		calls.Go(key, "outage", outageProbeTimeout, true, func(ctx context.Context) any {
			if err := c.probeIdentity(ctx, cfg, name); err != nil {
				return err
			}
			return nil
		})
	}
}

func (c *Controller) probed(ctx context.Context, name string, err error) {
	o, ok := c.outages.Complete(name, err, c.now(), c.opt.OutageProbe)
	if !ok {
		return
	}
	if err != nil {
		c.log.InfoContext(ctx, "host outage: probe failed", "identity", name, "err", o.Last)
		return
	}
	c.log.InfoContext(ctx, "host outage over: pools resume", "identity", name, "pools", o.Pools, "paused_for", c.now().Sub(o.Since))
}

// probeIdentity mints a fresh token for identity name and uses it: GET
// /rate_limit for GitHub, the viewer for Linear.
func (c *Controller) probeIdentity(ctx context.Context, cfg *config.Config, name string) error {
	id, ok := cfg.Identities[name]
	if !ok {
		return nil // a reload removed it: nothing left to wait for
	}
	target := ""
	if id.Kind == config.IdentityGitHubApp {
		if owners := slices.Sorted(maps.Keys(id.Installations)); len(owners) > 0 {
			target = owners[0] + "/probe"
		}
	}
	if err := c.minter.Probe(ctx, name, id, target); err != nil {
		return err
	}
	if config.IsLinear(id.Kind) {
		if _, err := c.linearFor(cfg, name).Viewer(ctx); err != nil {
			return err
		}
	}
	return nil
}
