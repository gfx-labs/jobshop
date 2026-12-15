package sessionmanager

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// resolutionClosed: ended on request by `session close` or Desk (JOB-111).
const resolutionClosed = "closed"

// Close ends a session now and frees its slot (JOB-111). The
// runner and host stop first (a running turn is cancelled), so nothing is
// claimed after the held list is read. Claimed tickets are handed back to
// their pool, or to p.Handoff, which reopens them without counting a step
// failure; EndSession then unassigns anything left. The session ticket,
// journal and worktree history stay as for any ended session.
func (c *Manager) Close(ctx context.Context, actor string, p rpc.SessionCloseParams) (any, error) {
	cfg := c.Config()
	if p.Handoff != "" {
		if _, ok := cfg.Pools[p.Handoff]; !ok {
			return nil, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Handoff)
		}
	}
	if p.DryRun {
		held, err := c.heldBy(ctx, p.ID, p.Handoff)
		if err != nil {
			return nil, err
		}
		return rpc.SessionCloseResult{ID: p.ID, DryRun: true, Held: held}, nil
	}

	c.Log.InfoContext(ctx, "session close requested", "session", p.ID, "by", actor)
	c.StopRunner(p.ID)
	held, err := c.heldBy(ctx, p.ID, p.Handoff)
	if err != nil {
		return nil, err
	}
	why := cmp.Or(strings.TrimSpace(p.Reason), "no reason given")
	for _, h := range held {
		// Pre-assigned tickets were never started: EndSession unassigns
		// them. A claimed one with no pool to go back to is released there
		// too, which counts a failed attempt for a step.
		if h.Pool == "" || (h.Status != domain.StatusInProgress && p.Handoff == "") {
			continue
		}
		note := fmt.Sprintf("Session %s was closed by %s (%s); handed back to pool %s.", p.ID, actor, why, h.Pool)
		rt, err := c.Store.Release(ctx, actor, h.ID, nil, store.Outcome{Pool: h.Pool, Note: note})
		if err != nil {
			c.Log.WarnContext(ctx, "session close: hand back", "session", p.ID, "ticket", h.ID, "err", err)
			continue
		}
		c.StepEvent(ctx, cfg, rt)
	}
	closed, err := c.Store.Close(ctx, actor, p.ID, nil, resolutionClosed)
	if err != nil {
		return nil, err
	}
	c.CountClose(ctx, closed)
	c.Metrics.SessionsEnded.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(closed.Pool),
		telemetry.AttrResolution.String(resolutionClosed)))
	_, _ = c.Store.AddComment(ctx, "controller", p.ID, fmt.Sprintf("Session closed by %s: %s", actor, why))
	c.EndSession(ctx, cfg, p.ID, "session closed by "+actor)
	return rpc.SessionCloseResult{ID: p.ID, Held: held, Session: &closed}, nil
}

// heldBy lists what session id holds, claimed or pre-assigned, with the
// pool each would go to: handoff when set, else its own.
func (c *Manager) heldBy(ctx context.Context, id, handoff string) ([]rpc.HeldTicket, error) {
	ts, err := c.Store.List(ctx, store.Filter{Holder: id, Statuses: []domain.Status{domain.StatusInProgress, domain.StatusOpen}})
	if err != nil {
		return nil, err
	}
	out := make([]rpc.HeldTicket, 0, len(ts))
	for _, t := range ts {
		out = append(out, rpc.HeldTicket{ID: t.ID, Title: t.Title, Kind: t.Kind, Status: t.Status, Pool: cmp.Or(handoff, t.Pool)})
	}
	return out, nil
}
