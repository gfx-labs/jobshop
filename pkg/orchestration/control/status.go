package control

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// statusWindow is how far back Merged and CompletedRuns look.
const statusWindow = rpc.StatusMergedDays * 24 * time.Hour

// statusControllerAuthor is the author of the comment that ends a wait.
const statusControllerAuthor = "controller"

// statusTargetsReason is why the targets section is unavailable: a target
// is a label on a GitHub or Linear issue, and no ticket or synced row keeps
// tracker labels, so only a live tracker call could list them (#1435).
const statusTargetsReason = "target labels live on GitHub and Linear issues; jobshop keeps no local copy and this read makes no tracker call"

// statusTargets is the targets source: the open items labeled target, or why
// they cannot be listed. A source that cannot answer sets Available false.
type statusTargets struct {
	Available bool
	Reason    string
	Items     []rpc.StatusTarget
}

// statusInput is everything buildStatusSummary reads.
type statusInput struct {
	Now     time.Time
	Targets statusTargets
	// Runs are the open runs and the runs closed since Now-statusWindow.
	Runs []domain.Ticket
	// Steps are the open steps and the steps closed since Now-statusWindow.
	Steps []domain.Ticket
	// Tasks are the tasks that changed since Now-statusWindow. They may wait
	// on a PR as steps do.
	Tasks []domain.Ticket
	// Comments are the comments of Steps and Tasks, by ticket id. Only the
	// ones updated since Now-statusWindow need to be present.
	Comments map[string][]domain.Comment
	// Blocked are the open tickets labeled blockedLabel.
	Blocked []domain.Ticket
	// Attention are the controller's attention rows.
	Attention []rpc.AttentionItem
}

// statusSummary is the work summary (#1435). It needs the attention grant, as
// the decisions it lists are the attention rows, which span all projects.
// Each read covers all runs at once, so the number of store calls does not
// depend on how many runs, steps or tickets there are.
func (c *Controller) statusSummary(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, "attention", "status summary"); err != nil {
		return nil, err
	}
	now := c.now()
	since := now.Add(-statusWindow)
	in := statusInput{Now: now, Targets: statusTargets{Reason: statusTargetsReason}}
	var err error
	if in.Runs, err = c.store.List(ctx, store.Filter{Kind: domain.KindRun, KeepClosedSince: since, Limit: store.NoLimit}); err != nil {
		return nil, err
	}
	if in.Steps, err = c.store.List(ctx, store.Filter{Kind: domain.KindStep, KeepClosedSince: since, Limit: store.NoLimit}); err != nil {
		return nil, err
	}
	if in.Tasks, err = c.store.List(ctx, store.Filter{Kind: domain.KindTask, Since: since, Limit: store.NoLimit}); err != nil {
		return nil, err
	}
	// A comment is never newer than its ticket's last update, so only
	// tickets updated in the window can hold a merge seen in it.
	var ids []string
	for _, ts := range [][]domain.Ticket{in.Steps, in.Tasks} {
		for _, t := range ts {
			if !t.UpdatedAt.Before(since) {
				ids = append(ids, t.ID)
			}
		}
	}
	if in.Comments, err = c.store.CommentsFor(ctx, ids); err != nil {
		return nil, err
	}
	if in.Blocked, err = c.store.List(ctx, store.Filter{
		Label: triggers.BlockedLabel, Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress}, Limit: store.NoLimit,
	}); err != nil {
		return nil, err
	}
	if in.Attention, err = attention.BuildRows(ctx, attentionSource{c: c, decisionsOnly: true}); err != nil {
		return nil, err
	}
	return buildStatusSummary(in), nil
}

// buildStatusSummary assembles the summary. Every list is non-nil.
func buildStatusSummary(in statusInput) rpc.StatusSummary {
	since := in.Now.Add(-statusWindow)
	runs := map[string]domain.Ticket{}
	for _, r := range in.Runs {
		runs[r.ID] = r
	}
	evidence := statusMergeEvidence(in)
	out := rpc.StatusSummary{
		At:        in.Now.UTC(),
		Targets:   buildStatusTargets(in.Targets),
		InFlight:  statusInFlight(in, runs),
		Blocked:   statusBlocked(in.Blocked),
		Decisions: statusDecisions(in),
	}
	out.Merged, out.CompletedRuns = statusMerged(in, since, runs, evidence)
	return out
}

func buildStatusTargets(t statusTargets) rpc.StatusTargets {
	if !t.Available {
		return rpc.StatusTargets{Reason: cmp.Or(t.Reason, "no source for target labels"), Items: []rpc.StatusTarget{}}
	}
	return rpc.StatusTargets{Available: true, Items: append([]rpc.StatusTarget{}, t.Items...)}
}

func statusInFlight(in statusInput, runs map[string]domain.Ticket) rpc.StatusInFlight {
	steps := map[string][]domain.Ticket{}
	for _, s := range in.Steps {
		if _, ok := runs[s.ParentID]; ok {
			steps[s.ParentID] = append(steps[s.ParentID], s)
		}
	}
	byWorkflow := map[string][]rpc.StatusRun{}
	n := 0
	for _, r := range in.Runs {
		if r.Status == domain.StatusClosed {
			continue
		}
		f, _ := domain.DecodeFields[domain.RunFields](r)
		ref, url := statusRefOf(r.Meta)
		sr := rpc.StatusRun{
			ID: r.ID, Project: r.Project, Key: f.Key, Title: r.Title, State: f.State,
			Ref: ref, URL: url, Since: r.CreatedAt.UTC(), Steps: statusActiveSteps(steps[r.ID]),
		}
		byWorkflow[f.Workflow] = append(byWorkflow[f.Workflow], sr)
		n++
	}
	out := rpc.StatusInFlight{Available: true, Runs: n, Workflows: []rpc.StatusWorkflowRuns{}}
	for _, w := range slices.Sorted(maps.Keys(byWorkflow)) {
		rs := byWorkflow[w]
		slices.SortFunc(rs, func(a, b rpc.StatusRun) int {
			return cmp.Or(a.Since.Compare(b.Since), strings.Compare(a.ID, b.ID))
		})
		out.Workflows = append(out.Workflows, rpc.StatusWorkflowRuns{Workflow: w, Runs: rs})
	}
	return out
}

// statusActiveSteps are the steps a session holds and the ones parked on a
// wait, in run order. Steps not yet reached are not active.
func statusActiveSteps(steps []domain.Ticket) []rpc.StatusStep {
	out := []rpc.StatusStep{}
	fields := make(map[string]domain.StepFields, len(steps))
	for _, s := range steps {
		fields[s.ID], _ = domain.DecodeFields[domain.StepFields](s)
	}
	slices.SortFunc(steps, func(a, b domain.Ticket) int {
		return cmp.Or(fields[a.ID].Index-fields[b.ID].Index, strings.Compare(a.ID, b.ID))
	})
	for _, s := range steps {
		f := fields[s.ID]
		st := rpc.StatusStep{ID: s.ID, Name: f.Step, Status: string(s.Status), Holder: s.Holder}
		switch {
		case s.Status == domain.StatusInProgress:
		case s.Status == domain.StatusOpen && f.Wait != nil:
			st.Wait = f.Wait.Reason
		default:
			continue
		}
		out = append(out, st)
	}
	return out
}

func statusBlocked(ts []domain.Ticket) rpc.StatusBlocked {
	out := rpc.StatusBlocked{Available: true, Items: []rpc.StatusBlockedItem{}}
	for _, t := range ts {
		if t.Status == domain.StatusClosed {
			continue
		}
		it := rpc.StatusBlockedItem{ID: t.ID, Project: t.Project, Kind: string(t.Kind), Title: t.Title, Since: t.CreatedAt.UTC()}
		if rep, ok := domain.DecodeMeta[struct {
			Note string    `json:"note"`
			By   string    `json:"by"`
			At   time.Time `json:"at"`
		}](t.Meta, "report"); ok {
			it.Note, it.By = rep.Note, rep.By
			if !rep.At.IsZero() {
				it.Since = rep.At.UTC()
			}
		}
		out.Items = append(out.Items, it)
	}
	slices.SortFunc(out.Items, func(a, b rpc.StatusBlockedItem) int {
		return cmp.Or(a.Since.Compare(b.Since), strings.Compare(a.ID, b.ID))
	})
	return out
}

// statusDecisionKinds are the attention kinds a person decides or answers. Host
// rows (pool, outage, config, resource, ingest, stale) stay in `attention`.
var statusDecisionKinds = []string{
	rpc.AttentionDecision, rpc.AttentionQuestion, rpc.AttentionTicket, rpc.AttentionRun, rpc.AttentionWait,
}

func statusDecisions(in statusInput) rpc.StatusDecisions {
	out := rpc.StatusDecisions{Available: true, Items: []rpc.StatusDecisionItem{}}
	for _, it := range in.Attention {
		if !slices.Contains(statusDecisionKinds, it.Kind) {
			continue
		}
		age := max(in.Now.Sub(it.Since), 0)
		out.Items = append(out.Items, rpc.StatusDecisionItem{Item: it, AgeSeconds: int64(age / time.Second)})
	}
	return out
}

// statusPR is one PR seen merged in a comment.
type statusPR struct {
	repo   string
	number int
	at     time.Time
	ticket domain.Ticket
}

func (p statusPR) key() string { return p.repo + "#" + strconv.Itoa(p.number) }

// The controller ends a wait with "Wait (<reason>) ended: <why>". A wait
// on a PR merge ends "condition met: <repo>#<n> merged"; a wait on a PR's
// checks or review ends "invalidated: <repo>#<n> merged" when the PR merges.
// Both prove a merge: the PR state came from GitHub when the wait was
// evaluated.
var (
	statusEndedRe  = regexp.MustCompile(`^Wait \((?s:.*?)\) ended: (?:condition met|invalidated): ([^\n]*)`)
	statusMergedRe = regexp.MustCompile(`^([\w.-]+/[\w.-]+)#(\d+) merged$`)
)

// statusMergeEvidence lists every merge a controller comment on a step or task
// records, earliest first per PR, one entry per PR.
func statusMergeEvidence(in statusInput) map[string]statusPR {
	found := map[string]statusPR{}
	for _, t := range slices.Concat(in.Steps, in.Tasks) {
		for _, c := range in.Comments[t.ID] {
			if c.Author != statusControllerAuthor {
				continue
			}
			m := statusEndedRe.FindStringSubmatch(c.Body)
			if m == nil {
				continue
			}
			for note := range strings.SplitSeq(m[1], "; ") {
				pm := statusMergedRe.FindStringSubmatch(strings.TrimSpace(note))
				if pm == nil {
					continue
				}
				n, _ := strconv.Atoi(pm[2])
				p := statusPR{repo: pm[1], number: n, at: c.CreatedAt.UTC(), ticket: t}
				// A PR merges once: the earliest sighting is the best time.
				if old, ok := found[p.key()]; !ok || p.at.Before(old.at) || (p.at.Equal(old.at) && p.ticket.ID < old.ticket.ID) {
					found[p.key()] = p
				}
			}
		}
	}
	return found
}

func statusMerged(in statusInput, since time.Time, runs map[string]domain.Ticket, evidence map[string]statusPR) (rpc.StatusMerged, rpc.StatusCompletedRuns) {
	m := rpc.StatusMerged{Available: true, Since: since.UTC(), PRs: []rpc.StatusPR{}}
	for _, p := range evidence {
		if p.at.Before(since) {
			continue
		}
		sp := rpc.StatusPR{
			Repo: p.repo, Number: p.number, At: p.at, Ticket: p.ticket.ID,
			URL: fmt.Sprintf("https://github.com/%s/pull/%d", p.repo, p.number),
		}
		if f, _ := domain.DecodeFields[domain.StepFields](p.ticket); p.ticket.Kind == domain.KindStep && f.Run != "" {
			sp.Run = f.Run
			if r, ok := runs[f.Run]; ok {
				rf, _ := domain.DecodeFields[domain.RunFields](r)
				sp.Key = rf.Key
				sp.Ref, _ = statusRefOf(r.Meta)
			}
		}
		m.PRs = append(m.PRs, sp)
	}
	slices.SortFunc(m.PRs, func(a, b rpc.StatusPR) int {
		return cmp.Or(b.At.Compare(a.At), strings.Compare(a.Repo, b.Repo), a.Number-b.Number)
	})
	m.Count = len(m.PRs)

	// A run with merge evidence at any time is not a bare completion.
	withMerge := map[string]bool{}
	for _, p := range evidence {
		if f, _ := domain.DecodeFields[domain.StepFields](p.ticket); f.Run != "" {
			withMerge[f.Run] = true
		}
	}
	c := rpc.StatusCompletedRuns{Available: true, Since: since.UTC(), Runs: []rpc.StatusCompletedRun{}}
	for _, r := range in.Runs {
		if r.Status != domain.StatusClosed || r.ClosedAt.Before(since) || withMerge[r.ID] {
			continue
		}
		f, _ := domain.DecodeFields[domain.RunFields](r)
		if f.State != domain.RunDone {
			continue
		}
		ref, url := statusRefOf(r.Meta)
		c.Runs = append(c.Runs, rpc.StatusCompletedRun{
			ID: r.ID, Project: r.Project, Workflow: f.Workflow, Key: f.Key, Title: r.Title, Ref: ref, URL: url, At: r.ClosedAt.UTC(),
		})
	}
	slices.SortFunc(c.Runs, func(a, b rpc.StatusCompletedRun) int {
		return cmp.Or(b.At.Compare(a.At), strings.Compare(a.ID, b.ID))
	})
	c.Count = len(c.Runs)
	return m, c
}

// statusRefOf is the issue or PR a ticket's meta names: a Linear key, or
// owner/repo#n for GitHub. Empty when the meta names none.
func statusRefOf(meta json.RawMessage) (ref, url string) {
	if len(meta) == 0 {
		return "", ""
	}
	var m struct {
		GitHub struct {
			Repo  string `json:"repo"`
			Issue any    `json:"issue"`
			PR    any    `json:"pr"`
		} `json:"github"`
		Linear struct {
			Issue     string `json:"issue"`
			Workspace string `json:"workspace"`
		} `json:"linear"`
	}
	if json.Unmarshal(meta, &m) != nil {
		return "", ""
	}
	switch {
	case m.Linear.Issue != "":
		if m.Linear.Workspace != "" {
			url = "https://linear.app/" + m.Linear.Workspace + "/issue/" + m.Linear.Issue
		}
		return m.Linear.Issue, url
	case m.GitHub.Repo != "" && m.GitHub.Issue != nil:
		return fmt.Sprintf("%s#%v", m.GitHub.Repo, m.GitHub.Issue), fmt.Sprintf("https://github.com/%s/issues/%v", m.GitHub.Repo, m.GitHub.Issue)
	case m.GitHub.Repo != "" && m.GitHub.PR != nil:
		return fmt.Sprintf("%s#%v", m.GitHub.Repo, m.GitHub.PR), fmt.Sprintf("https://github.com/%s/pull/%v", m.GitHub.Repo, m.GitHub.PR)
	}
	return "", ""
}
