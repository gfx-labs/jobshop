// Package status builds the work summary behind status.summary (#1435):
// targets, runs in flight, blocked work, merged PRs and decisions waiting.
//
// It is a read model. The controller reads tickets, comments and attention
// rows in batches, checks the grant, and hands them to Build with the
// current time; Build reads nothing and writes nothing, so a test fixes the
// clock and the data.
package status

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Window is how far back Merged and CompletedRuns look.
const Window = rpc.StatusMergedDays * 24 * time.Hour

// BlockedLabel is the label `report blocked` puts on a ticket.
const BlockedLabel = "blocked"

// controller is the author of the comment that ends a wait.
const controller = "controller"

// Targets is the targets source: the open items labeled target, or why they
// cannot be listed. A source that cannot answer sets Available false.
type Targets struct {
	Available bool
	Reason    string
	Items     []rpc.StatusTarget
}

// Input is everything Build reads.
type Input struct {
	Now     time.Time
	Targets Targets
	// Runs are the open runs and the runs closed since Now-Window.
	Runs []domain.Ticket
	// Steps are the open steps and the steps closed since Now-Window.
	Steps []domain.Ticket
	// Tasks are the tasks that changed since Now-Window. They may wait on a
	// PR as steps do.
	Tasks []domain.Ticket
	// Comments are the comments of Steps and Tasks, by ticket id. Only the
	// ones updated since Now-Window need to be present.
	Comments map[string][]domain.Comment
	// Blocked are the open tickets labeled BlockedLabel.
	Blocked []domain.Ticket
	// Attention are the controller's attention rows.
	Attention []rpc.AttentionItem
}

// Build assembles the summary. Every list is non-nil.
func Build(in Input) rpc.StatusSummary {
	since := in.Now.Add(-Window)
	runs := map[string]domain.Ticket{}
	for _, r := range in.Runs {
		runs[r.ID] = r
	}
	evidence := mergeEvidence(in)
	out := rpc.StatusSummary{
		At:        in.Now.UTC(),
		Targets:   targets(in.Targets),
		InFlight:  inFlight(in, runs),
		Blocked:   blocked(in.Blocked),
		Decisions: decisions(in),
	}
	out.Merged, out.CompletedRuns = merged(in, since, runs, evidence)
	return out
}

func targets(t Targets) rpc.StatusTargets {
	if !t.Available {
		return rpc.StatusTargets{Reason: cmp.Or(t.Reason, "no source for target labels"), Items: []rpc.StatusTarget{}}
	}
	return rpc.StatusTargets{Available: true, Items: append([]rpc.StatusTarget{}, t.Items...)}
}

func inFlight(in Input, runs map[string]domain.Ticket) rpc.StatusInFlight {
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
		ref, url := refOf(r.Meta)
		sr := rpc.StatusRun{
			ID: r.ID, Project: r.Project, Key: f.Key, Title: r.Title, State: f.State,
			Ref: ref, URL: url, Since: r.CreatedAt.UTC(), Steps: activeSteps(steps[r.ID]),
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

// activeSteps are the steps a session holds and the ones parked on a wait,
// in run order. Steps not yet reached are not active.
func activeSteps(steps []domain.Ticket) []rpc.StatusStep {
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

func blocked(ts []domain.Ticket) rpc.StatusBlocked {
	out := rpc.StatusBlocked{Available: true, Items: []rpc.StatusBlockedItem{}}
	for _, t := range ts {
		if t.Status == domain.StatusClosed {
			continue
		}
		it := rpc.StatusBlockedItem{ID: t.ID, Project: t.Project, Kind: string(t.Kind), Title: t.Title, Since: t.CreatedAt.UTC()}
		var m struct {
			Report struct {
				Note string    `json:"note"`
				By   string    `json:"by"`
				At   time.Time `json:"at"`
			} `json:"report"`
		}
		if json.Unmarshal(t.Meta, &m) == nil {
			it.Note, it.By = m.Report.Note, m.Report.By
			if !m.Report.At.IsZero() {
				it.Since = m.Report.At.UTC()
			}
		}
		out.Items = append(out.Items, it)
	}
	slices.SortFunc(out.Items, func(a, b rpc.StatusBlockedItem) int {
		return cmp.Or(a.Since.Compare(b.Since), strings.Compare(a.ID, b.ID))
	})
	return out
}

// decisionKinds are the attention kinds a person decides or answers. Host
// rows (pool, outage, config, resource, ingest, stale) stay in `attention`.
var decisionKinds = []string{
	rpc.AttentionDecision, rpc.AttentionQuestion, rpc.AttentionTicket, rpc.AttentionRun, rpc.AttentionWait,
}

func decisions(in Input) rpc.StatusDecisions {
	out := rpc.StatusDecisions{Available: true, Items: []rpc.StatusDecisionItem{}}
	for _, it := range in.Attention {
		if !slices.Contains(decisionKinds, it.Kind) {
			continue
		}
		age := max(in.Now.Sub(it.Since), 0)
		out.Items = append(out.Items, rpc.StatusDecisionItem{Item: it, AgeSeconds: int64(age / time.Second)})
	}
	return out
}

// pr is one PR seen merged in a comment.
type pr struct {
	repo   string
	number int
	at     time.Time
	ticket domain.Ticket
}

func (p pr) key() string { return p.repo + "#" + strconv.Itoa(p.number) }

// The controller ends a wait with "Wait (<reason>) ended: <why>". A wait
// on a PR merge ends "condition met: <repo>#<n> merged"; a wait on a PR's
// checks or review ends "invalidated: <repo>#<n> merged" when the PR merges.
// Both prove a merge: the PR state came from GitHub when the wait was
// evaluated.
var (
	endedRe  = regexp.MustCompile(`^Wait \((?s:.*?)\) ended: (?:condition met|invalidated): ([^\n]*)`)
	mergedRe = regexp.MustCompile(`^([\w.-]+/[\w.-]+)#(\d+) merged$`)
)

// mergeEvidence lists every merge a controller comment on a step or task
// records, earliest first per PR, one entry per PR.
func mergeEvidence(in Input) map[string]pr {
	found := map[string]pr{}
	for _, t := range slices.Concat(in.Steps, in.Tasks) {
		for _, c := range in.Comments[t.ID] {
			if c.Author != controller {
				continue
			}
			m := endedRe.FindStringSubmatch(c.Body)
			if m == nil {
				continue
			}
			for note := range strings.SplitSeq(m[1], "; ") {
				pm := mergedRe.FindStringSubmatch(strings.TrimSpace(note))
				if pm == nil {
					continue
				}
				n, _ := strconv.Atoi(pm[2])
				p := pr{repo: pm[1], number: n, at: c.CreatedAt.UTC(), ticket: t}
				// A PR merges once: the earliest sighting is the best time.
				if old, ok := found[p.key()]; !ok || p.at.Before(old.at) || (p.at.Equal(old.at) && p.ticket.ID < old.ticket.ID) {
					found[p.key()] = p
				}
			}
		}
	}
	return found
}

func merged(in Input, since time.Time, runs map[string]domain.Ticket, evidence map[string]pr) (rpc.StatusMerged, rpc.StatusCompletedRuns) {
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
				sp.Ref, _ = refOf(r.Meta)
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
		ref, url := refOf(r.Meta)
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

// refOf is the issue or PR a ticket's meta names: a Linear key, or
// owner/repo#n for GitHub. Empty when the meta names none.
func refOf(meta json.RawMessage) (ref, url string) {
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
