package control

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// current resolves an omitted ticket id to the session's one in-progress
// claim. Current work is derived from claims rather than stored, so it can
// never disagree with them.
func (c *Controller) current(ctx context.Context, sc scope, id string) (string, error) {
	if id != "" {
		return id, nil
	}
	if sc.admin {
		return "", fmt.Errorf("%w: ticket id is required", domain.ErrInvalid)
	}
	held, err := c.store.List(ctx, store.Filter{Holder: sc.session, Status: domain.StatusInProgress})
	if err != nil {
		return "", err
	}
	switch len(held) {
	case 0:
		return "", fmt.Errorf("%w: session holds no ticket; pass an id", domain.ErrInvalid)
	case 1:
		return held[0].ID, nil
	}
	return "", fmt.Errorf("%w: session holds %d tickets; pass an id", domain.ErrInvalid, len(held))
}

func (c *Controller) currentWhoami(ctx context.Context, w rpc.Whoami, id string) (string, error) {
	return c.current(ctx, scopeOf(w), id)
}

// currentTicket loads the explicit ticket or the caller's sole claim.
func (c *Controller) currentTicket(ctx context.Context, sc scope, id string) (domain.Ticket, error) {
	id, err := c.current(ctx, sc, id)
	if err != nil {
		return domain.Ticket{}, err
	}
	return c.store.Get(ctx, id)
}

func claimOf(t domain.Ticket) store.Claim {
	return store.Claim{TicketID: t.ID, Holder: t.Holder, Fence: t.Fence, LeaseUntil: t.LeaseUntil}
}

// heldClaim returns the claim for id. Sessions must hold it; admin acts on
// whatever claim is current.
func (c *Controller) heldClaim(ctx context.Context, sc scope, id string) (store.Claim, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return store.Claim{}, err
	}
	if t.Status != domain.StatusInProgress {
		return store.Claim{}, fmt.Errorf("%w: %s is %s", domain.ErrNotHolder, id, t.Status)
	}
	if !sc.admin && t.Holder != sc.session {
		return store.Claim{}, fmt.Errorf("%w: %s is held by %s", domain.ErrNotHolder, id, t.Holder)
	}
	return claimOf(t), nil
}

func (c *Controller) heldClaimWhoami(ctx context.Context, w rpc.Whoami, id string) (store.Claim, error) {
	return c.heldClaim(ctx, scopeOf(w), id)
}

// grantedClaim is the claim on id for a session whose pool holds the
// ticket-release grant, when the ticket is held by another session of its
// project. It returns notHolder otherwise.
func (c *Controller) grantedClaim(ctx context.Context, sc scope, id string, notHolder error) (store.Claim, error) {
	if sc.admin || !c.hasGrant(sc, "ticket-release") {
		return store.Claim{}, notHolder
	}
	t, err := c.store.Get(ctx, id)
	if err != nil || t.Status != domain.StatusInProgress || t.Project != sc.project {
		return store.Claim{}, notHolder
	}
	c.log.InfoContext(ctx, "release by grant", "ticket", id, "holder", t.Holder, "by", sc.actor)
	return claimOf(t), nil
}

// claim claims a specific ticket or resumes or picks work for a holder.
func (c *Controller) claim(ctx context.Context, sc scope, p rpc.ClaimParams) (any, error) {
	holder, pool := p.Holder, p.Pool
	if !sc.admin {
		if holder != "" && holder != sc.session {
			return nil, forbidden("a session claims only for itself")
		}
		holder = sc.session
		if pool == "" {
			pool = sc.pool
		}
	} else if holder == "" {
		return nil, fmt.Errorf("%w: admin claims need --holder", domain.ErrInvalid)
	}
	if !sc.admin && p.ID == "" && c.outages.Paused(pool) {
		// A host outage (JOB-194) pauses the pool's claims.
		return nil, fmt.Errorf("%w: pool %s is paused by a host outage", domain.ErrNoWork, pool)
	}
	var (
		r   rpc.ClaimResult
		err error
	)
	if p.ID != "" {
		if t, gerr := c.store.Get(ctx, p.ID); gerr == nil && (t.Status != domain.StatusInProgress || t.Holder != holder) {
			if err := c.claimHook(ctx, sc, t); err != nil {
				return nil, err
			}
		}
		r.Ticket, r.Claim, err = c.store.Claim(ctx, p.ID, holder, c.leaseDur())
	} else {
		proj, perr := c.project(sc, p.Project)
		if perr != nil {
			return nil, perr
		}
		// Resuming held work is not a new claim, so it skips claim hooks.
		held, _ := c.store.List(ctx, store.Filter{Holder: holder, Status: domain.StatusInProgress, Limit: 1})
		if len(held) == 0 && c.sessionCordon(ctx, holder) != nil {
			// A cordoned session takes no new work (#281); it may still
			// claim a ticket pre-assigned to it by id.
			return nil, fmt.Errorf("%w: session %s is cordoned", domain.ErrNoWork, holder)
		}
		r.Ticket, r.Claim, err = c.store.ClaimNext(ctx, c.claimNext(c.config(), pool, c.sessionRepo(ctx, holder), store.ClaimNext{
			Project: proj, Pool: pool, Holder: holder, Lease: c.leaseDur(),
		}))
		if err == nil && len(held) == 0 {
			if herr := c.claimHook(ctx, sc, r.Ticket); herr != nil {
				// ClaimNext picks atomically, so the hook sees the ticket
				// after the pick. A refused pick is deferred, not failed,
				// so the next claim moves on to other work.
				until := c.now().Add(claimDenyDefer)
				if _, rerr := c.store.Release(ctx, "", r.Claim.TicketID, &r.Claim, store.Outcome{Reason: herr.Error(), Until: until}); rerr != nil {
					c.log.ErrorContext(ctx, "release after claim hook", "ticket", r.Ticket.ID, "err", rerr)
				}
				return nil, herr
			}
		}
	}
	if err != nil {
		return nil, err
	}
	c.metrics.Claims.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.Ticket.Pool)))
	if r.Ticket.Kind == domain.KindStep && r.Ticket.ParentID != "" {
		c.noteExistingPRs(ctx, r.Ticket, true) // JOB-219
		c.runChanged(ctx, r.Ticket.ParentID)   // a batch is running once a member step is claimed
	}
	return r, nil
}

func (c *Controller) heartbeat(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	cl, err := c.heldClaim(ctx, sc, id)
	if err != nil {
		return nil, err
	}
	return c.store.Heartbeat(ctx, cl, c.leaseDur())
}

// release hands a claim back immediately or defers it until a future time.
func (c *Controller) release(ctx context.Context, sc scope, p rpc.ReleaseParams) (any, error) {
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	cl, err := c.heldClaim(ctx, sc, id)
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
		if !p.Until.After(c.now()) {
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
		if cur, gerr := c.store.Get(ctx, id); gerr == nil {
			if why, held := c.outages.Hold(cur); held {
				// Not an attempt of the step's own (JOB-194).
				return c.releaseForOutage(ctx, c.config(), "", cl, "released", why)
			}
		}
	}
	t, err := c.store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: p.Reason, Until: until})
	if err != nil {
		return nil, err
	}
	if until.IsZero() {
		// A plain release of a step counts as a failed attempt.
		c.recordStepFailure(ctx, t, "released", p.Reason)
	} else if !sc.admin {
		// A single-use session parks on a ticket it deferred (JOB-189).
		c.assignDeferred(ctx, t, sc.session)
	}
	c.stepEvent(ctx, c.config(), t)
	return t, nil
}

// handoff re-pools, releases and notes a ticket in one store write (#492).
// A session hands off only the ticket it holds; admin, or a pool granted
// "handoff" (triage), any open ticket.
func (c *Controller) handoff(ctx context.Context, sc scope, p rpc.HandoffParams) (any, error) {
	if err := p.Validate(c.config()); err != nil {
		return nil, err
	}
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	var cl *store.Claim
	if !c.hasGrant(sc, "handoff") {
		h, err := c.heldClaim(ctx, sc, id)
		if err != nil {
			return nil, forbidden("handoff of a ticket this session does not hold: %v", err)
		}
		cl = &h
	}
	t, err := c.store.Release(ctx, sc.actor, id, cl, store.Outcome{Pool: p.Pool, Note: p.Note})
	if err != nil {
		return nil, err
	}
	c.stepEvent(ctx, c.config(), t)
	return t, nil
}

// closeTicket closes under the current configuration for a live request.
func (c *Controller) closeTicket(ctx context.Context, sc scope, p rpc.CloseParams) (any, error) {
	return c.closeTicketIn(ctx, c.config(), sc, p)
}

// closeTicketIn uses the caller's config snapshot when closing a chat (JOB-104).
func (c *Controller) closeTicketIn(ctx context.Context, cfg *config.Config, sc scope, p rpc.CloseParams) (any, error) {
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if err := p.Normalize(); err != nil {
		return nil, err
	}
	var cl *store.Claim
	if !sc.admin {
		h, err := c.heldClaim(ctx, sc, id)
		if err != nil {
			return nil, err
		}
		cl = &h
	}
	if err := c.checkStepResolution(ctx, sc, id, p.Resolution); err != nil {
		return nil, err
	}
	if p.Resolution == domain.ResolutionRequestChanges {
		if p.Output != nil || p.Outcome != "" {
			return nil, fmt.Errorf("%w: request_changes accepts findings, not a successful result", domain.ErrInvalid)
		}
		t, err := c.conversations().CloseRequestChanges(ctx, cfg, sc.identity(), id, cl, p.Comment)
		if err != nil {
			return nil, err
		}
		// Within the cap the step is open again: count the close it made.
		counted := t
		counted.Resolution = domain.ResolutionRequestChanges
		c.countClose(ctx, counted)
		c.reconcileParents(ctx, cfg, t.ParentID)
		return t, nil
	}
	if strings.TrimSpace(p.Comment) != "" {
		if _, err := store.AddComment(ctx, c.store, sc.actor, id, p.Comment); err != nil {
			return nil, err
		}
	}
	var result *store.StepResult
	cur, err := c.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if cur.Kind == domain.KindStep {
		if p.Outcome != "" && !config.OutcomePattern.MatchString(p.Outcome) {
			return nil, fmt.Errorf("%w: invalid outcome %q", domain.ErrInvalid, p.Outcome)
		}
		f, err := domain.DecodeFields[domain.StepFields](cur)
		if err != nil {
			return nil, err
		}
		if p.Resolution == "done" {
			if err := hooks.CheckStepOutput(cfg.Automation.OutputBytes, f.OutputSchema, p.Output); err != nil {
				p.Resolution, p.Outcome, p.Output = "failed", "", nil
				if _, err := store.AddComment(ctx, c.store, "controller", id, "Invalid structured output: "+err.Error()); err != nil {
					return nil, err
				}
			}
		}
		result = &store.StepResult{Revision: cur.Revision, Outcome: p.Outcome, Output: p.Output}
	} else if p.Outcome != "" || p.Output != nil {
		return nil, fmt.Errorf("%w: outcome and output require a workflow step", domain.ErrInvalid)
	}
	if p.Resolution == domain.ResolutionRebase {
		if cur, err := c.store.Get(ctx, id); err == nil {
			res, why := c.rebaseResolution(ctx, cur)
			if why != "" {
				if _, err := store.AddComment(ctx, c.store, "controller", id, why); err != nil {
					c.log.WarnContext(ctx, "rebase check comment", "step", id, "err", err)
				}
			}
			p.Resolution = res
		}
	}
	if p.Resolution == "failed" && cl != nil {
		// A step failing while its pool's credentials are broken is the
		// host's failure (JOB-194): hand it back, count no attempt.
		if why, held := c.outages.Hold(cur); held {
			if _, err := c.releaseForOutage(ctx, cfg, sc.actor, *cl, "closed failed", why); err != nil {
				return nil, err
			}
			return c.store.Get(ctx, id)
		}
	}
	if p.Outcome == "pr" && p.Resolution == "done" {
		c.noteExistingPRs(ctx, cur, false) // JOB-219: the step is recording its PR
	}
	t, err := c.store.Release(ctx, sc.actor, id, cl, store.Outcome{Close: p.Resolution, StepResult: result})
	if err != nil {
		return nil, err
	}
	c.countClose(ctx, t)
	if p.Resolution == "failed" {
		c.recordStepFailure(ctx, t, "closed failed", failedReason(t))
	}
	if t.Kind == domain.KindStep && t.ParentID != "" {
		c.reconcileParents(ctx, cfg, t.ParentID)
		// The steps after this one may be ready now (JOB-193). Not in
		// reconcileParents: sweepRuns calls that every pass.
		if domain.StepFinished(t) {
			c.wakePass()
		}
	}
	if t.Kind == domain.KindSession {
		c.stopRunner(t.ID)
		c.endSession(ctx, cfg, t.ID, "session closed")
	}
	c.escalationClosed(ctx, t)
	c.wakeQuestionClosed(t)
	return t, nil
}

// checkStepResolution refuses a step close whose resolution the run
// engine does not act on (JOB-92). A free-text resolution closed the step
// but never finished it (store.StepFinished), so the run stayed open.
// skipped is the controller's: only an admin caller may set it.
func (c *Controller) checkStepResolution(ctx context.Context, sc scope, id, res string) error {
	switch res {
	case "done", "failed", domain.ResolutionRebase, domain.ResolutionRequestChanges, domain.RunCancelled:
		return nil
	case domain.StepSkipped:
		if sc.admin {
			return nil
		}
	}
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return err
	}
	if t.Kind != domain.KindStep {
		return nil
	}
	return fmt.Errorf("%w: step %s takes resolution done, failed, rebase, request_changes or cancelled, not %q; put a summary in a comment (jobshop comment) and a verdict in --outcome",
		domain.ErrInvalid, id, res)
}

// countClose counts both RPC and supervisor closes by pool, kind and resolution.
func (c *Controller) countClose(ctx context.Context, t domain.Ticket) {
	c.metrics.Closes.Add(ctx, 1, metric.WithAttributes(
		telemetry.AttrPool.String(t.Pool), telemetry.AttrKind.String(string(t.Kind)),
		telemetry.AttrResolution.String(t.Resolution)))
}
