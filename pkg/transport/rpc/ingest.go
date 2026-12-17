package rpc

import (
	"encoding/json"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// IngestDrainParams is ingest.drain. Spool, if set, drains that spool
// database instead of the configured one.
type IngestDrainParams struct {
	Spool string `json:"spool,omitempty" help:"Spool database to drain (default the controller's ingest.spool)."`
}

// IngestDrainResult counts one `ingest drain` pass (#335): spool rows
// moved, how many were new inbox items, and rows moved to spool_bad.
type IngestDrainResult struct {
	Moved int `json:"moved"`
	Fresh int `json:"fresh"`
	Bad   int `json:"bad"`
}

// Ingest worker methods (#443): an external `jobshop ingest work`
// process claims pending inbox items, runs the admission hooks itself
// and reports the outcome. Each call is also the worker's heartbeat.
var (
	MethodIngestClaim   = register("ingest.claim", IngestClaimParams{}, IngestClaimResult{})
	MethodIngestAdmit   = register("ingest.admit", IngestAdmitParams{}, domain.InboxItem{})
	MethodIngestWorkers = register("ingest.workers", empty{}, IngestWorkersResult{})
	// MethodIngestDispatch dispatches admitted items as the calling
	// worker (#633). Params IngestClaimParams.
	MethodIngestDispatch = register("ingest.dispatch", IngestClaimParams{}, IngestDispatchResult{})
	// MethodIngestNext is the inbox long poll (#679): it returns when the
	// inbox changed since After, or after TimeoutMS.
	MethodIngestNext = register("ingest.next", IngestNextParams{}, IngestNextResult{})
	// MethodIngestNotify is a receiver's "I spooled something" (#679):
	// the controller drains now instead of on its timer.
	MethodIngestNotify = register("ingest.notify", empty{}, nil)
)

// IngestNextParams is ingest.next. After is the Seq the caller last saw
// (0 the first time). TimeoutMS bounds the wait; 0 is 30s, and the
// controller caps it below the CLI call deadline.
type IngestNextParams struct {
	After     int64 `json:"after"`
	TimeoutMS int64 `json:"timeout_ms,omitempty"`
}

// IngestNextResult is the inbox change count now. Changed is false when
// the wait timed out.
type IngestNextResult struct {
	Seq     int64 `json:"seq"`
	Changed bool  `json:"changed"`
}

// IngestDispatchResult is how many admitted items one ingest.dispatch
// claimed and handed off.
type IngestDispatchResult struct {
	Dispatched int `json:"dispatched"`
}

// IngestClaimParams is ingest.claim. Worker is a stable id per process.
type IngestClaimParams struct {
	Worker string `json:"worker"`
	Host   string `json:"host,omitempty"`
}

// IngestClaimResult is a leased pending item with the hooks to run and
// the event's project; Item nil when nothing is pending. Answered: a
// human already closed a hold for the item, so validating hooks are
// skipped.
type IngestClaimResult struct {
	Item     *domain.InboxItem      `json:"item,omitempty"`
	Hooks    []config.AdmissionHook `json:"hooks,omitempty"`
	Project  string                 `json:"project,omitempty"`
	Answered bool                   `json:"answered,omitempty"`
	LeaseMS  int64                  `json:"lease_ms,omitempty"` // lease length; clocks may differ
}

// IngestAdmitParams reports a run of the hooks on a claimed item. Run
// is the worker's hook run (events, results, denies and asks); the
// controller decides the state from it.
type IngestAdmitParams struct {
	Worker string          `json:"worker"`
	ID     int64           `json:"id"`
	Run    json.RawMessage `json:"run"`
}

// IngestWorker is one external worker's last heartbeat.
type IngestWorker struct {
	ID        string    `json:"id"`
	Host      string    `json:"host,omitempty"`
	Seen      time.Time `json:"seen"`
	LastClaim time.Time `json:"last_claim,omitzero"`
	Admitted  int64     `json:"admitted"`
}

// IngestWorkersResult lists external workers and inbox counts by state.
type IngestWorkersResult struct {
	Mode    string           `json:"mode"`
	Workers []IngestWorker   `json:"workers"`
	Counts  map[string]int64 `json:"counts"`
}

// Activity sources (#255).
const (
	ActivityGitHub = "github"
	ActivityLinear = "linear"
)

// ActivityItem is one external event: a push, PR, review, comment, CI
// result or Linear change. Ref is the issue or PR number (GitHub) or the
// issue key (Linear) it refers to; Tickets are the Jobshop runs and
// tickets whose meta.github or meta.linear names that ref.
type ActivityItem struct {
	ID      string    `json:"id"`
	Source  string    `json:"source"`
	Repo    string    `json:"repo,omitempty"` // owner/name, or the Linear team key
	Kind    string    `json:"kind"`
	Actor   string    `json:"actor"`
	Bot     bool      `json:"bot,omitempty"`
	At      time.Time `json:"at"`
	Title   string    `json:"title"`
	Body    string    `json:"body,omitempty"`
	URL     string    `json:"url,omitempty"`
	Ref     string    `json:"ref,omitempty"`
	PR      bool      `json:"pr,omitempty"`
	Tickets []string  `json:"tickets,omitempty"`
	// Redacted is set when the controller masked secrets in what the
	// item records (#574).
	Redacted bool `json:"redacted,omitempty"`
}

// ActivityListParams filters activity.list. Bots is "humans", "bots" or
// "" (all). Ticket keeps items linked to that run or ticket.
type ActivityListParams struct {
	Since  time.Duration `json:"since,omitempty" help:"Only items newer than this, e.g. 1h."`
	Source string        `json:"source,omitempty" enum:",github,linear" default:"" help:"github or linear."`
	Repo   string        `json:"repo,omitempty" help:"owner/name, or a Linear team key."`
	Kind   string        `json:"kind,omitempty" help:"push, pr, merge, review, review_comment, comment, issue, branch, release, ci, state, assignee."`
	Actor  string        `json:"actor,omitempty" help:"Login or Linear name."`
	Bots   string        `json:"bots,omitempty" enum:",all,humans,bots" default:"" help:"humans, bots or all (default)."`
	Ticket string        `json:"ticket,omitempty" short:"t" help:"Only items linked to this run or ticket."`
	Limit  int           `json:"limit,omitempty" default:"50" help:"Most items to print, newest first."`
}

// ActivityListResult is newest first. Sources lists every polled repo and
// team, for filter chips.
type ActivityListResult struct {
	Items   []ActivityItem `json:"items"`
	Sources []string       `json:"sources"`
}

// ActivityRecordParams records one outside call a session made through
// `jobshop gh` (#349). Action is the guard action name; Target is
// owner/name, with #n for a PR or issue.
type ActivityRecordParams struct {
	Action   string `json:"action"`
	Repo     string `json:"repo,omitempty"`
	Target   string `json:"target,omitempty"`
	Decision string `json:"decision"`
	ExitCode int    `json:"exit_code"`
	Command  string `json:"command,omitempty"`
}

// LinearIntakeParams names a Linear team key (JOB-121).
type LinearIntakeParams struct {
	Team string `json:"team"`
}

// LinearIntakeResult is what Linear intake (linear_issue_no_run) takes
// from the team. Watched is false when no signal watches the team; States
// is empty when a watching signal takes any state.
type LinearIntakeResult struct {
	Watched bool     `json:"watched"`
	States  []string `json:"states,omitempty"`
}

// LinearTeamsResult lists the Linear team keys of the host's identities
// (config ActivityTeams), so `linear list` and `linear search` can default
// --team when there is exactly one (JOB-201).
type LinearTeamsResult struct {
	Teams []string `json:"teams"`
}
