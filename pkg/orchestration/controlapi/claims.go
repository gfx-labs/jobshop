package controlapi

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Claim claims a specific ticket or resumes or picks work for a holder.
func (c *Service) Claim(ctx context.Context, sc rpc.Whoami, p rpc.ClaimParams) (any, error) {
	holder, pool := p.Holder, p.Pool
	if !sc.Admin {
		if holder != "" && holder != sc.Session {
			return nil, Forbidden("a session claims only for itself")
		}
		holder = sc.Session
		if pool == "" {
			pool = sc.Pool
		}
	} else if holder == "" {
		return nil, fmt.Errorf("%w: admin claims need --holder", domain.ErrInvalid)
	}
	if !sc.Admin && p.ID == "" && c.Outages.Paused(pool) {
		// A host outage (JOB-194) pauses the pool's claims.
		return nil, fmt.Errorf("%w: pool %s is paused by a host outage", domain.ErrNoWork, pool)
	}
	var (
		r   rpc.ClaimResult
		err error
	)
	if p.ID != "" {
		if t, gerr := c.Store.Get(ctx, p.ID); gerr == nil && (t.Status != domain.StatusInProgress || t.Holder != holder) {
			if err := c.ClaimHook(ctx, sc, t); err != nil {
				return nil, err
			}
		}
		r.Ticket, r.Claim, err = c.Store.Claim(ctx, p.ID, holder, c.LeaseDur())
	} else {
		proj, perr := c.Project(sc, p.Project)
		if perr != nil {
			return nil, perr
		}
		// Resuming held work is not a new claim, so it skips claim hooks.
		held, _ := c.Store.List(ctx, store.Filter{Holder: holder, Status: domain.StatusInProgress, Limit: 1})
		if len(held) == 0 && c.SessionCordon(ctx, holder) != nil {
			// A cordoned session takes no new work (#281); it may still
			// claim a ticket pre-assigned to it by id.
			return nil, fmt.Errorf("%w: session %s is cordoned", domain.ErrNoWork, holder)
		}
		r.Ticket, r.Claim, err = c.Store.ClaimNext(ctx, c.ClaimNext(c.Config(), pool, c.SessionRepo(ctx, holder), store.ClaimNext{
			Project: proj, Pool: pool, Holder: holder, Lease: c.LeaseDur(),
		}))
		if err == nil && len(held) == 0 {
			if herr := c.ClaimHook(ctx, sc, r.Ticket); herr != nil {
				// ClaimNext picks atomically, so the hook sees the ticket
				// after the pick. A refused pick is deferred, not failed,
				// so the next claim moves on to other work.
				until := c.Now().Add(c.ClaimDenyDefer)
				if _, rerr := c.Store.Release(ctx, "", r.Claim.TicketID, &r.Claim, store.Outcome{Reason: herr.Error(), Until: until}); rerr != nil {
					c.Log.ErrorContext(ctx, "release after claim hook", "ticket", r.Ticket.ID, "err", rerr)
				}
				return nil, herr
			}
		}
	}
	if err != nil {
		return nil, err
	}
	c.Metrics.Claims.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.Ticket.Pool)))
	if r.Ticket.Kind == domain.KindStep && r.Ticket.ParentID != "" {
		c.NoteExistingPRs(ctx, r.Ticket, true) // JOB-219
		c.RunChanged(ctx, r.Ticket.ParentID)   // a batch is running once a member step is claimed
	}
	return r, nil
}

func (c *Service) heartbeat(ctx context.Context, sc rpc.Whoami, p rpc.IDParams) (any, error) {
	id, err := c.Current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	cl, err := c.HeldClaim(ctx, sc, id)
	if err != nil {
		return nil, err
	}
	return c.Store.Heartbeat(ctx, cl, c.LeaseDur())
}

// Release hands a claim back immediately or defers it until a future time.
func (c *Service) Release(ctx context.Context, sc rpc.Whoami, p rpc.ReleaseParams) (any, error) {
	id, err := c.Current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	cl, err := c.HeldClaim(ctx, sc, id)
	if errors.Is(err, domain.ErrNotHolder) {
		// An escalation chat may hand back a blocked worker's ticket
		// (pool grant ticket-release), in its own project only.
		cl, err = c.grantedClaim(ctx, sc, id, err)
	}
	if err != nil {
		return nil, err
	}
	var until time.Time
	if p.Until != nil {
		if !p.Until.After(c.Now()) {
			return nil, fmt.Errorf("%w: until must be in the future", domain.ErrInvalid)
		}
		if !p.TimeWait {
			if err := workflow.TimerHint(p.Reason); err != nil {
				return nil, err
			}
		}
		until = *p.Until
	}
	if until.IsZero() {
		if cur, gerr := c.Store.Get(ctx, id); gerr == nil {
			if why, held := c.Outages.Hold(cur); held {
				// Not an attempt of the step's own (JOB-194).
				return c.ReleaseForOutage(ctx, c.Config(), "", cl, "released", why)
			}
		}
	}
	t, err := c.Store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: p.Reason, Until: until})
	if err != nil {
		return nil, err
	}
	if until.IsZero() {
		// A plain release of a step counts as a failed attempt.
		c.RecordStepFailure(ctx, t, "released", p.Reason)
	} else if !sc.Admin {
		// A single-use session parks on a ticket it deferred (JOB-189).
		c.AssignDeferred(ctx, t, sc.Session)
	}
	c.StepEvent(ctx, c.Config(), t)
	return t, nil
}

// handoff re-pools, releases and notes a ticket in one store write (#492).
// A session hands off only the ticket it holds; admin, or a pool granted
// "handoff" (triage), any open ticket.
func (c *Service) handoff(ctx context.Context, sc rpc.Whoami, p rpc.HandoffParams) (any, error) {
	if err := p.Validate(c.Config()); err != nil {
		return nil, err
	}
	id, err := c.Current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	var cl *store.Claim
	if !c.hasGrant(sc, "handoff") {
		h, err := c.HeldClaim(ctx, sc, id)
		if err != nil {
			return nil, Forbidden("handoff of a ticket this session does not hold: %v", err)
		}
		cl = &h
	}
	t, err := c.Store.Release(ctx, sc.Actor, id, cl, store.Outcome{Pool: p.Pool, Note: p.Note})
	if err != nil {
		return nil, err
	}
	c.StepEvent(ctx, c.Config(), t)
	return t, nil
}
