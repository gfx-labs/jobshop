package prcheck

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Revert learnings (#272): when the activity feed sees a merged PR that
// reverts a PR merged through a pr-work run, record one correction on
// that run. The feed already polls every worked repo with ETags, so a
// check costs one PR fetch per new merge and nothing when idle.

// prWorkRun returns the pr-work run whose steps posted a link to
// repo#n (the "PR <url> head <sha>" handoff), so only PRs jobshop
// merged through a run count.
func prWorkRun(ctx context.Context, st store.Store, repo string, n int) (domain.Ticket, bool) {
	runs, err := st.List(ctx, store.Filter{Kind: domain.KindRun, Order: store.OrderNewest})
	if err != nil {
		return domain.Ticket{}, false
	}
	for _, r := range runs {
		rf, err := domain.DecodeFields[domain.RunFields](r)
		if err != nil || rf.Workflow != "pr-work" || !strings.EqualFold(domain.MetaString(r.Meta, "github", "repo"), repo) {
			continue
		}
		for s, cs := range runComments(ctx, st, r) {
			for _, th := range threads.Implicit(s, cs) {
				if th.PR && th.Number == n && strings.EqualFold(th.Repo, repo) {
					return r, true
				}
			}
		}
	}
	return domain.Ticket{}, false
}

// revertKey marks a revert learning so a later poll or a restart does
// not record the same revert twice.
func revertKey(repo string, n int) string { return fmt.Sprintf("revert %s#%d", repo, n) }

// Correction is a new revert learning for the controller to record.
type Correction struct {
	Run          domain.Ticket
	Summary, Fix string
}

// Revert returns nil for unrelated merges and previously recorded reverts.
func Revert(ctx context.Context, st store.Store, src github.PullSource, repo string, n int) (*Correction, error) {
	pr, err := src.PullRequest(ctx, repo, n)
	if err != nil {
		return nil, err
	}
	if !pr.Merged || !github.IsRevert(pr) {
		return nil, nil
	}
	orig, err := github.RevertedPR(ctx, src, repo, pr)
	if err != nil || orig.Number == 0 {
		return nil, err
	}
	run, ok := prWorkRun(ctx, st, repo, orig.Number)
	if !ok {
		return nil, nil
	}
	key := revertKey(repo, pr.Number)
	prior, err := knowledge.ListLearnings(ctx, st, store.LearningFilter{Ticket: run.ID, Kind: domain.LearningCorrection})
	if err != nil {
		return nil, err
	}
	for _, l := range prior {
		if strings.HasPrefix(l.Summary, key+":") {
			return nil, nil
		}
	}
	issue := ""
	var m struct {
		GitHub struct {
			Issue any `json:"issue"`
		} `json:"github"`
	}
	if json.Unmarshal(run.Meta, &m) == nil {
		if i := github.RefNumber(m.GitHub.Issue); i > 0 {
			issue = fmt.Sprintf(" for issue #%d", i)
		}
	}
	summary := fmt.Sprintf("%s: PR #%d%s (run %s) was reverted by PR #%d %s",
		key, orig.Number, issue, run.ID, pr.Number, pr.HTMLURL)
	return &Correction{Run: run, Summary: summary, Fix: pr.Body}, nil
}
