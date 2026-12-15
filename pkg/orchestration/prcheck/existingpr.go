package prcheck

import (
	"context"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Existing PR check (JOB-219): two sessions built the same fix because
// nothing showed the second one that a PR for the issue was open or had
// just merged. When an implement step of pr-work (or a prefixed copy, or
// pr-work-linear) is claimed, and again when the step records a PR (a
// "PR <url>" comment, or the close with outcome pr), the controller
// comments the open and merged PRs that name the issue. It only shows:
// nothing here refuses a claim, a comment or a close, and a GitHub
// failure is logged and skipped.

// maxExistingPRLines bounds the PRs one comment lists.
const maxExistingPRLines = 8

// ImplementIssue returns the repo and issue of an implement step of a
// pr-work run, and the run. ok is false for any other ticket.
func ImplementIssue(ctx context.Context, st store.Store, step domain.Ticket) (run domain.Ticket, ref github.IssueRef, ok bool) {
	if step.Kind != domain.KindStep || step.ParentID == "" {
		return run, ref, false
	}
	sf, err := domain.DecodeFields[domain.StepFields](step)
	if err != nil || sf.Step != "implement" {
		return run, ref, false
	}
	run, err = st.Get(ctx, step.ParentID)
	if err != nil {
		return run, ref, false
	}
	rf, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil || (!strings.HasSuffix(rf.Workflow, "pr-work") && !strings.HasSuffix(rf.Workflow, "pr-work-linear")) {
		return run, ref, false
	}
	ref.Repo = domain.MetaString(run.Meta, "github", "repo")
	if ref.Repo == "" {
		return run, ref, false
	}
	for _, th := range threads.Implicit(run, nil) {
		switch {
		case th.Linear != "":
			ref.Key = th.Linear
		case !th.PR && ref.Key == "":
			ref.Number = th.Number
		}
	}
	return run, ref, ref.Key != "" || ref.Number > 0
}

// runOwnPRs is the set of "repo#n" PRs the run's tickets link in their
// comments: the PRs its own sessions opened. The controller's comments are
// skipped: they quote the PRs of other sessions.
func runOwnPRs(ctx context.Context, st store.Store, run domain.Ticket) map[string]bool {
	own := map[string]bool{}
	for _, cs := range runComments(ctx, st, run) {
		for _, cm := range cs {
			if cm.Author == "controller" || strings.HasPrefix(cm.Author, threads.GitHubAuthorPrefix) || strings.HasPrefix(cm.Author, threads.LinearAuthorPrefix) {
				continue
			}
			for _, th := range github.PRRefs(cm.Body) {
				own[prKey(th.Repo, th.Number)] = true
			}
		}
	}
	return own
}

// Existing returns the duplicate-work notice for a claim or PR record.
// At PR record time only another session's PR warrants a comment.
func Existing(ctx context.Context, st store.Store, lister github.PullLister, run domain.Ticket, ref github.IssueRef, atClaim bool) (string, error) {
	pulls, err := lister.ListPulls(ctx, ref.Repo)
	if err != nil {
		return "", err
	}
	own := runOwnPRs(ctx, st, run)
	var open, merged []github.PullSummary
	foreignOpen, foreignAny := false, false
	for _, p := range pulls {
		if (!p.Open && !p.Merged) || !github.NamesIssue(p, ref) {
			continue
		}
		if p.Open {
			open = append(open, p)
		} else {
			merged = append(merged, p)
		}
		if !own[prKey(ref.Repo, p.Number)] {
			foreignAny = true
			foreignOpen = foreignOpen || p.Open
		}
	}
	if !atClaim && !foreignAny {
		return "", nil
	}
	if len(open)+len(merged) == 0 {
		return fmt.Sprintf("Existing PR check: no open or merged PR in %s names %s.", ref.Repo, ref), nil
	}
	return existingPRText(ref, own, open, merged, foreignOpen), nil
}

// prKey is the key of runOwnPRs.
func prKey(repo string, n int) string { return fmt.Sprintf("%s#%d", strings.ToLower(repo), n) }

// existingPRText is the comment: the first line says whether an open PR
// from another session exists, then one line per PR.
func existingPRText(ref github.IssueRef, own map[string]bool, open, merged []github.PullSummary, foreign bool) string {
	var b strings.Builder
	if foreign {
		fmt.Fprintf(&b, "Open PR from another session already names %s. Read it before you build or push: this may be duplicate work.", ref)
	} else {
		fmt.Fprintf(&b, "Existing PRs name %s (none open from another session).", ref)
	}
	n := 0
	line := func(state string, p github.PullSummary) {
		if n++; n > maxExistingPRLines {
			return
		}
		mine := ""
		if own[prKey(ref.Repo, p.Number)] {
			mine = " (this run)"
		}
		fmt.Fprintf(&b, "\n- %s #%d%s: %s %s", state, p.Number, mine, oneLine(p.Title), p.URL)
	}
	for _, p := range open {
		line("open", p)
	}
	for _, p := range merged {
		line("merged", p)
	}
	if n > maxExistingPRLines {
		fmt.Fprintf(&b, "\n- and %d more", n-maxExistingPRLines)
	}
	return b.String()
}

// oneLine keeps a PR title on one line and short.
func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 100 {
		return string(r[:100]) + "..."
	}
	return s
}
