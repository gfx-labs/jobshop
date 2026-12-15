package controlapi

import (
	"context"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// CloseTicket closes under the current configuration for a live request.
func (c *Service) CloseTicket(ctx context.Context, sc rpc.Whoami, p rpc.CloseParams) (any, error) {
	return c.CloseTicketIn(ctx, c.Config(), sc, p)
}

// CloseTicketIn uses the caller's config snapshot when closing a chat (JOB-104).
func (c Pass) CloseTicketIn(ctx context.Context, cfg *config.Config, sc rpc.Whoami, p rpc.CloseParams) (any, error) {
	id, err := c.Current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if err := p.Normalize(); err != nil {
		return nil, err
	}
	var cl *store.Claim
	if !sc.Admin {
		h, err := c.HeldClaim(ctx, sc, id)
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
		t, err := c.CloseRequestChanges(ctx, cfg, sc, id, cl, p.Comment)
		if err != nil {
			return nil, err
		}
		// Within the cap the step is open again: count the close it made.
		counted := t
		counted.Resolution = domain.ResolutionRequestChanges
		c.CountClose(ctx, counted)
		c.ReconcileParents(ctx, cfg, t.ParentID)
		return t, nil
	}
	if strings.TrimSpace(p.Comment) != "" {
		if _, err := store.AddComment(ctx, c.Store, sc.Actor, id, p.Comment); err != nil {
			return nil, err
		}
	}
	var result *store.StepResult
	cur, err := c.Store.Get(ctx, id)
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
				if _, err := store.AddComment(ctx, c.Store, "controller", id, "Invalid structured output: "+err.Error()); err != nil {
					return nil, err
				}
			}
		}
		result = &store.StepResult{Revision: cur.Revision, Outcome: p.Outcome, Output: p.Output}
	} else if p.Outcome != "" || p.Output != nil {
		return nil, fmt.Errorf("%w: outcome and output require a workflow step", domain.ErrInvalid)
	}
	if p.Resolution == domain.ResolutionRebase {
		if cur, err := c.Store.Get(ctx, id); err == nil {
			res, why := c.RebaseResolution(ctx, cur)
			if why != "" {
				if _, err := store.AddComment(ctx, c.Store, "controller", id, why); err != nil {
					c.Log.WarnContext(ctx, "rebase check comment", "step", id, "err", err)
				}
			}
			p.Resolution = res
		}
	}
	if p.Resolution == "failed" && cl != nil {
		// A step failing while its pool's credentials are broken is the
		// host's failure (JOB-194): hand it back, count no attempt.
		if why, held := c.Outages.Hold(cur); held {
			if _, err := c.ReleaseForOutage(ctx, cfg, sc.Actor, *cl, "closed failed", why); err != nil {
				return nil, err
			}
			return c.Store.Get(ctx, id)
		}
	}
	if p.Outcome == "pr" && p.Resolution == "done" {
		c.NoteExistingPRs(ctx, cur, false) // JOB-219: the step is recording its PR
	}
	t, err := c.Store.Release(ctx, sc.Actor, id, cl, store.Outcome{Close: p.Resolution, StepResult: result})
	if err != nil {
		return nil, err
	}
	c.CountClose(ctx, t)
	if p.Resolution == "failed" {
		c.RecordStepFailure(ctx, t, "closed failed", c.FailedReason(t))
	}
	if t.Kind == domain.KindStep && t.ParentID != "" {
		c.ReconcileParents(ctx, cfg, t.ParentID)
		// The steps after this one may be ready now (JOB-193). Not in
		// reconcileParents: sweepRuns calls that every pass.
		if domain.StepFinished(t) {
			c.WakePass()
		}
	}
	if t.Kind == domain.KindSession {
		c.StopRunner(t.ID)
		c.EndSession(ctx, cfg, t.ID, "session closed")
	}
	c.EscalationClosed(ctx, t)
	c.WakeQuestionClosed(t)
	return t, nil
}

// checkStepResolution refuses a step close whose resolution the run
// engine does not act on (JOB-92). A free-text resolution closed the step
// but never finished it (store.StepFinished), so the run stayed open.
// skipped is the controller's: only an admin caller may set it.
func (c Pass) checkStepResolution(ctx context.Context, sc rpc.Whoami, id, res string) error {
	switch res {
	case "done", "failed", domain.ResolutionRebase, domain.ResolutionRequestChanges, domain.RunCancelled:
		return nil
	case domain.StepSkipped:
		if sc.Admin {
			return nil
		}
	}
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return err
	}
	if t.Kind != domain.KindStep {
		return nil
	}
	return fmt.Errorf("%w: step %s takes resolution done, failed, rebase, request_changes or cancelled, not %q; put a summary in a comment (jobshop comment) and a verdict in --outcome",
		domain.ErrInvalid, id, res)
}

// CountClose counts both RPC and supervisor closes by pool, kind and resolution.
func (c Pass) CountClose(ctx context.Context, t domain.Ticket) {
	c.Metrics.Closes.Add(ctx, 1, metric.WithAttributes(
		telemetry.AttrPool.String(t.Pool), telemetry.AttrKind.String(string(t.Kind)),
		telemetry.AttrResolution.String(t.Resolution)))
}
