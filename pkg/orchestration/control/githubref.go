package control

import (
	"context"
	"math"
	"strconv"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/prcheck"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// backfillGitHubRepo adds meta.github.repo to runs created before work
// references carried the repo (#183), and to their steps and escalation
// tickets. The repo comes from the run's workflow config: the database
// does not know it, so this is a controller pass, not a SQL migration.
// Runs whose workflow is gone or names no repo are left alone. It is
// idempotent and runs at every start.
func (c *Controller) backfillGitHubRepo(ctx context.Context) error {
	cfg := c.config()
	runs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun, Limit: math.MaxInt32})
	if err != nil {
		return err
	}
	n := 0
	for _, run := range runs {
		updates, err := prcheck.RepoBackfill(ctx, c.store, cfg, run)
		if err != nil {
			return err
		}
		for _, t := range updates {
			if _, err := c.store.Update(ctx, "controller", t.ID, store.Update{Meta: t.Meta, IfRevision: t.Revision}); err != nil {
				c.log.WarnContext(ctx, "backfill github repo", "ticket", t.ID, "err", err)
				continue
			}
			n++
		}
	}
	if n > 0 {
		c.log.InfoContext(ctx, "backfilled meta.github.repo", "tickets", n)
	}
	return nil
}

// existingPRTimeout bounds the PR list read, which runs inside the claim,
// comment or close call.
const existingPRTimeout = 20 * time.Second

// noteExistingPRs comments on implement step the PRs that name its issue.
// atClaim is true at the claim, which comments even when there are none (so
// the agent can tell the check ran); at a PR record it comments only when
// a PR from another session exists.
func (c *Controller) noteExistingPRs(ctx context.Context, step domain.Ticket, atClaim bool) {
	run, ref, ok := prcheck.ImplementIssue(ctx, c.store, step)
	if !ok {
		return
	}
	lister, ok := c.activitySource().(github.PullLister)
	if !ok {
		c.log.DebugContext(ctx, "existing PR check: no PR source", "step", step.ID)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, existingPRTimeout)
	defer cancel()
	text, err := prcheck.Existing(ctx, c.store, lister, run, ref, atClaim)
	if err != nil {
		c.log.WarnContext(ctx, "existing PR check", "step", step.ID, "repo", ref.Repo, "err", err)
		return
	}
	if text != "" {
		c.commentOnce(ctx, step.ID, text)
	}
}

// notePRRecorded runs the check after body, a comment on step, linked a PR
// in the run's repo.
func (c *Controller) notePRRecorded(ctx context.Context, step domain.Ticket, body string) {
	if len(github.PRRefs(body)) == 0 {
		return
	}
	c.noteExistingPRs(ctx, step, false)
}

func (c *Controller) rebaseResolution(ctx context.Context, step domain.Ticket) (string, string) {
	src, _ := c.activitySource().(github.PullSource)
	return prcheck.RebaseResolution(ctx, c.store, src, c.log, step)
}

// checkReverts looks at newly seen merge items and records a correction
// for each revert of a pr-work PR. Errors only log: the feed goes on.
func (c *Controller) checkReverts(ctx context.Context, src github.PullSource, items []rpc.ActivityItem) {
	for _, it := range items {
		if it.Source != rpc.ActivityGitHub || it.Kind != "merge" || it.Ref == "" {
			continue
		}
		n, err := strconv.Atoi(it.Ref)
		if err != nil {
			continue
		}
		correction, err := prcheck.Revert(ctx, c.store, src, it.Repo, n)
		if err != nil {
			c.log.WarnContext(ctx, "revert check", "repo", it.Repo, "pr", n, "err", err)
			continue
		}
		if correction != nil {
			c.record(ctx, domain.LearningCorrection, correction.Run, correction.Summary, correction.Fix)
		}
	}
}
