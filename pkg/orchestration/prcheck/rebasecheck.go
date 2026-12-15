package prcheck

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Rebase check (#511): close -r rebase routes a run back without counting
// a failure, which relies on the agent judging the conflict. Before
// accepting it on a step whose run has a PR, read the PR's mergeable
// state: only dirty (conflicts) or behind justify a rebase. Anything else
// closes as failed. An unreadable or not yet computed state keeps the
// rebase and logs a WARN.

// RebaseResolution returns the resolution a rebase close on step gets:
// "failed" when the run's PR has no conflict with its base, else
// domain.ResolutionRebase. The second value is the comment explaining a
// change.
func RebaseResolution(ctx context.Context, st store.Store, src github.PullSource, log *slog.Logger, step domain.Ticket) (string, string) {
	if step.Kind != domain.KindStep || step.ParentID == "" {
		return domain.ResolutionRebase, ""
	}
	run, err := st.Get(ctx, step.ParentID)
	if err != nil {
		return domain.ResolutionRebase, ""
	}
	repo, n := "", 0
	for t, cs := range runComments(ctx, st, run) {
		for _, th := range threads.Implicit(t, cs) {
			if th.PR {
				repo, n = th.Repo, th.Number // the last linked PR wins
			}
		}
	}
	if n == 0 {
		return domain.ResolutionRebase, ""
	}
	if src == nil {
		log.WarnContext(ctx, "rebase check: no PR source", "step", step.ID, "repo", repo, "pr", n)
		return domain.ResolutionRebase, ""
	}
	pr, err := src.PullRequest(ctx, repo, n)
	state := strings.ToLower(pr.MergeableState)
	needs, known := github.NeedsRebase(pr.MergeableState)
	if err != nil || !known {
		log.WarnContext(ctx, "rebase check: merge state unreadable, accepting rebase", "step", step.ID, "repo", repo, "pr", n, "state", state, "err", err)
		return domain.ResolutionRebase, ""
	}
	if needs {
		return domain.ResolutionRebase, ""
	}
	return "failed", fmt.Sprintf("close -r rebase counted as failed: PR %s#%d merge state is %s, not dirty or behind, so no rebase is needed.", repo, n, state)
}
