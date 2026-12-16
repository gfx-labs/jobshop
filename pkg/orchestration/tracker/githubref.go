package tracker

import (
	"context"
	"fmt"
	"iter"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Existing PR check (JOB-219): two sessions built the same fix because
// nothing showed the second one that a PR for the issue was open or had
// just merged. When an implement step of pr-work (or a prefixed copy, or
// pr-work-linear) is claimed, and again when the step records a PR (a
// "PR <url>" comment, or the close with outcome pr), the controller
// comments the open and merged PRs that name the issue. It only shows:
// nothing here refuses a claim, a comment or a close, and a GitHub
// failure is logged and skipped.

const (
	// existingPRTimeout bounds the PR list read, which runs inside the claim,
	// comment or close call.
	existingPRTimeout = 20 * time.Second

	// maxExistingPRLines bounds the PRs one comment lists.
	maxExistingPRLines = 8
)

// runComments visits the run first, then its steps in index order. Skip
// unreadable threads without losing the rest of the run's PR references.
func runComments(ctx context.Context, st store.Store, run domain.Ticket) iter.Seq2[domain.Ticket, []domain.Comment] {
	return func(yield func(domain.Ticket, []domain.Comment) bool) {
		steps, err := store.Children(ctx, st, run.ID)
		if err != nil {
			return
		}
		for _, t := range append([]domain.Ticket{run}, steps...) {
			cs, err := store.Comments(ctx, st, t.ID)
			if err == nil && !yield(t, cs) {
				return
			}
		}
	}
}

// NoteExistingPRs comments on implement step the PRs that name its issue.
// atClaim is true at the claim, which comments even when there are none (so
// the agent can tell the check ran); at a PR record it comments only when
// a PR from another session exists.
func (s *Service) NoteExistingPRs(ctx context.Context, step domain.Ticket, atClaim bool) {
	st := s.d.Store()
	run, ref, ok := implementIssue(ctx, st, step)
	if !ok {
		return
	}
	lister, ok := s.ActivitySource().(github.PullLister)
	if !ok {
		s.d.Log().DebugContext(ctx, "existing PR check: no PR source", "step", step.ID)
		return
	}
	ctx, cancel := context.WithTimeout(ctx, existingPRTimeout)
	defer cancel()
	pulls, err := lister.ListPulls(ctx, ref.Repo)
	if err != nil {
		s.d.Log().WarnContext(ctx, "existing PR check", "step", step.ID, "repo", ref.Repo, "err", err)
		return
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
		return
	}
	s.d.CommentOnce(ctx, step.ID, existingPRText(ref, own, open, merged, foreignOpen))
}

// NotePRRecorded runs the check after body, a comment on step, linked a PR
// in the run's repo.
func (s *Service) NotePRRecorded(ctx context.Context, step domain.Ticket, body string) {
	if len(github.PRRefs(body)) == 0 {
		return
	}
	s.NoteExistingPRs(ctx, step, false)
}

// implementIssue returns the repo and issue of an implement step of a
// pr-work run, and the run. ok is false for any other ticket.
func implementIssue(ctx context.Context, st store.Store, step domain.Ticket) (run domain.Ticket, ref github.IssueRef, ok bool) {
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

// prKey is the key of runOwnPRs.
func prKey(repo string, n int) string { return fmt.Sprintf("%s#%d", strings.ToLower(repo), n) }

// existingPRText is the comment: the first line says whether an open PR
// from another session exists, then one line per PR.
func existingPRText(ref github.IssueRef, own map[string]bool, open, merged []github.PullSummary, foreign bool) string {
	if len(open)+len(merged) == 0 {
		return fmt.Sprintf("Existing PR check: no open or merged PR in %s names %s.", ref.Repo, ref)
	}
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
func (s *Service) RebaseResolution(ctx context.Context, step domain.Ticket) (string, string) {
	if step.Kind != domain.KindStep || step.ParentID == "" {
		return domain.ResolutionRebase, ""
	}
	st := s.d.Store()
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
	src, _ := s.ActivitySource().(github.PullSource)
	if src == nil {
		s.d.Log().WarnContext(ctx, "rebase check: no PR source", "step", step.ID, "repo", repo, "pr", n)
		return domain.ResolutionRebase, ""
	}
	pr, err := src.PullRequest(ctx, repo, n)
	state := strings.ToLower(pr.MergeableState)
	needs, known := github.NeedsRebase(pr.MergeableState)
	if err != nil || !known {
		s.d.Log().WarnContext(ctx, "rebase check: merge state unreadable, accepting rebase", "step", step.ID, "repo", repo, "pr", n, "state", state, "err", err)
		return domain.ResolutionRebase, ""
	}
	if needs {
		return domain.ResolutionRebase, ""
	}
	return "failed", fmt.Sprintf("close -r rebase counted as failed: PR %s#%d merge state is %s, not dirty or behind, so no rebase is needed.", repo, n, state)
}

// Revert learnings (#272): when the activity feed sees a merged PR that
// reverts a PR merged through a pr-work run, record one correction on
// that run. The feed already polls every worked repo with ETags, so a
// check costs one PR fetch per new merge and nothing when idle.

// checkReverts looks at newly seen merge items and records a correction
// for each revert of a pr-work PR. Errors only log: the feed goes on.
func (s *Service) checkReverts(ctx context.Context, src github.PullSource, items []rpc.ActivityItem) {
	for _, it := range items {
		if it.Source != rpc.ActivityGitHub || it.Kind != "merge" || it.Ref == "" {
			continue
		}
		n, err := strconv.Atoi(it.Ref)
		if err != nil {
			continue
		}
		if err := s.checkRevert(ctx, src, it.Repo, n); err != nil {
			s.d.Log().WarnContext(ctx, "revert check", "repo", it.Repo, "pr", n, "err", err)
		}
	}
}

func (s *Service) checkRevert(ctx context.Context, src github.PullSource, repo string, n int) error {
	pr, err := src.PullRequest(ctx, repo, n)
	if err != nil {
		return err
	}
	if !pr.Merged || !github.IsRevert(pr) {
		return nil
	}
	orig, err := github.RevertedPR(ctx, src, repo, pr)
	if err != nil || orig.Number == 0 {
		return err
	}
	st := s.d.Store()
	run, ok := prWorkRun(ctx, st, repo, orig.Number)
	if !ok {
		return nil
	}
	key := fmt.Sprintf("revert %s#%d", repo, pr.Number)
	prior, err := knowledge.ListLearnings(ctx, st, store.LearningFilter{Ticket: run.ID, Kind: domain.LearningCorrection})
	if err != nil {
		return err
	}
	for _, l := range prior {
		if strings.HasPrefix(l.Summary, key+":") {
			return nil
		}
	}
	issue := ""
	if gh, ok := domain.DecodeMeta[struct {
		Issue any `json:"issue"`
	}](run.Meta, "github"); ok {
		if i := github.RefNumber(gh.Issue); i > 0 {
			issue = fmt.Sprintf(" for issue #%d", i)
		}
	}
	summary := fmt.Sprintf("%s: PR #%d%s (run %s) was reverted by PR #%d %s",
		key, orig.Number, issue, run.ID, pr.Number, pr.HTMLURL)
	s.d.Record(ctx, domain.LearningCorrection, run, summary, pr.Body)
	return nil
}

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
