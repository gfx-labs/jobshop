package rpc

import "time"

// MethodStatusSummary is the work summary behind Desk's status view and
// `jobshop status` (#1435): targets, runs in flight, blocked work, merged
// PRs and decisions waiting. It is read-only and calls no tracker.
var MethodStatusSummary = register("status.summary", empty{}, StatusSummary{})

// StatusMergedDays is the rolling window of StatusSummary.Merged, in days.
const StatusMergedDays = 7

// StatusSummary is one read of the five sections. Each section has its own
// Available flag, so a source that cannot answer is not mistaken for zero.
// Empty lists are [], never null.
type StatusSummary struct {
	At            time.Time           `json:"at"`
	Targets       StatusTargets       `json:"targets"`
	InFlight      StatusInFlight      `json:"in_flight"`
	Blocked       StatusBlocked       `json:"blocked"`
	Merged        StatusMerged        `json:"merged"`
	CompletedRuns StatusCompletedRuns `json:"completed_runs"`
	Decisions     StatusDecisions     `json:"decisions"`
}

// StatusTargets are the open items labeled target. Available is false when
// the labels are not in local data; Reason says why.
type StatusTargets struct {
	Available bool           `json:"available"`
	Reason    string         `json:"reason,omitempty"`
	Items     []StatusTarget `json:"items"`
}

// StatusTarget is one target. Checked and Unchecked count checklist boxes
// and are meaningful only when HasChecklist is set.
type StatusTarget struct {
	Ref          string `json:"ref"`
	Title        string `json:"title"`
	URL          string `json:"url,omitempty"`
	HasChecklist bool   `json:"has_checklist"`
	Checked      int    `json:"checked"`
	Unchecked    int    `json:"unchecked"`
}

// StatusInFlight groups open runs by workflow, in workflow name order.
type StatusInFlight struct {
	Available bool                 `json:"available"`
	Reason    string               `json:"reason,omitempty"`
	Runs      int                  `json:"runs"`
	Workflows []StatusWorkflowRuns `json:"workflows"`
}

// StatusWorkflowRuns is the open runs of one workflow, oldest first.
type StatusWorkflowRuns struct {
	Workflow string      `json:"workflow"`
	Runs     []StatusRun `json:"runs"`
}

// StatusRun is an open run. State is the run's fields.state (running or
// needs_human). Ref is the issue or PR the run was started for, when known.
type StatusRun struct {
	ID      string       `json:"id"`
	Project string       `json:"project"`
	Key     string       `json:"key,omitempty"`
	Title   string       `json:"title"`
	State   string       `json:"state"`
	Ref     string       `json:"ref,omitempty"`
	URL     string       `json:"url,omitempty"`
	Since   time.Time    `json:"since"`
	Steps   []StatusStep `json:"steps"`
}

// StatusStep is an active step: claimed by a session or parked on a wait.
type StatusStep struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Status string `json:"status"`
	Holder string `json:"holder,omitempty"`
	// Wait is the reason of the wait the step is parked on.
	Wait string `json:"wait,omitempty"`
}

// StatusBlocked are the open tickets labeled blocked: the set
// `report blocked` marks.
type StatusBlocked struct {
	Available bool                `json:"available"`
	Reason    string              `json:"reason,omitempty"`
	Items     []StatusBlockedItem `json:"items"`
}

// StatusBlockedItem is a blocked ticket. Note, By and Since come from its
// last report, when it has one; Since is the ticket's creation otherwise.
type StatusBlockedItem struct {
	ID      string    `json:"id"`
	Project string    `json:"project"`
	Kind    string    `json:"kind"`
	Title   string    `json:"title"`
	Note    string    `json:"note,omitempty"`
	By      string    `json:"by,omitempty"`
	Since   time.Time `json:"since"`
}

// StatusMerged are the distinct PRs with recorded merge evidence in the
// window [Since, At]: a finished wait on a PR merge, or one the merge
// invalidated. At is when the controller saw the merge, not GitHub's
// merged_at. Count equals len(PRs). Available is false when the read
// could not look for evidence; zero PRs with Available true means none.
type StatusMerged struct {
	Available bool       `json:"available"`
	Reason    string     `json:"reason,omitempty"`
	Since     time.Time  `json:"since"`
	Count     int        `json:"count"`
	PRs       []StatusPR `json:"prs"`
}

// StatusPR is a merged PR. Ticket is the ticket whose wait recorded the
// merge; Run, Key and Ref name its run and issue when the ticket is a step.
type StatusPR struct {
	Repo   string    `json:"repo"`
	Number int       `json:"number"`
	URL    string    `json:"url"`
	At     time.Time `json:"at"`
	Ticket string    `json:"ticket"`
	Run    string    `json:"run,omitempty"`
	Key    string    `json:"key,omitempty"`
	Ref    string    `json:"ref,omitempty"`
}

// StatusCompletedRuns are runs that finished done in the window with no
// merge evidence. A run that finished does not prove a merge, so these are
// shown as completed runs, never as merges.
type StatusCompletedRuns struct {
	Available bool                 `json:"available"`
	Reason    string               `json:"reason,omitempty"`
	Since     time.Time            `json:"since"`
	Count     int                  `json:"count"`
	Runs      []StatusCompletedRun `json:"runs"`
}

// StatusCompletedRun is one completed run.
type StatusCompletedRun struct {
	ID       string    `json:"id"`
	Project  string    `json:"project"`
	Workflow string    `json:"workflow"`
	Key      string    `json:"key,omitempty"`
	Title    string    `json:"title"`
	Ref      string    `json:"ref,omitempty"`
	URL      string    `json:"url,omitempty"`
	At       time.Time `json:"at"`
}

// StatusDecisions are the attention items that wait on a human decision:
// decisions, questions, needs-human tickets and runs, and waits past their
// timeout. Host rows (pools, outages, config, ingest, resources) are left
// to `attention`.
type StatusDecisions struct {
	Available bool                 `json:"available"`
	Reason    string               `json:"reason,omitempty"`
	Items     []StatusDecisionItem `json:"items"`
}

// StatusDecisionItem is an attention item with its age at StatusSummary.At.
type StatusDecisionItem struct {
	Item       AttentionItem `json:"item"`
	AgeSeconds int64         `json:"age_seconds"`
}
