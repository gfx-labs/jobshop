package rpc

import (
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// DrainParams drains (or with Undrain, undrains) one pool, or every pool
// and session when Pool is empty. Undrain with no Pool clears all drains.
type DrainParams struct {
	Pool    string `json:"pool,omitempty" help:"${pool_help}"`
	Undrain bool   `json:"undrain,omitempty" kong:"-"`
}

// PoolParams names one pool.
type PoolParams struct {
	Pool string `json:"pool" arg:"" help:"Pool name."`
}

// PoolStatusResult lists pools that start no sessions: Quarantined until
// reload or unquarantine (with the spawn error), Paused until a time
// after crash-looping.
type PoolStatusResult struct {
	Quarantined map[string]string    `json:"quarantined"`
	Paused      map[string]time.Time `json:"paused"`
	// Outages are pools paused because the host cannot get credentials
	// for an identity they use (JOB-194), until its probe succeeds.
	Outages map[string]PoolOutage `json:"outages,omitempty"`
	// Pools are the ticket pools' scale columns (#281).
	Pools []PoolScale `json:"pools,omitempty"`
	// HostMax is limits.max_sessions; 0 means no host cap.
	HostMax int `json:"host_max,omitempty"`
	// Disabled are pools set enabled: false (JOB-24): validated, not run.
	Disabled []string `json:"disabled,omitempty"`
}

// PoolOutage is why a pool is paused by a host outage (JOB-194).
type PoolOutage struct {
	Identity string `json:"identity"`
	// Reason is the latest mint or probe error, one line.
	Reason    string    `json:"reason"`
	Since     time.Time `json:"since"`
	NextProbe time.Time `json:"next_probe"`
}

// PoolListParams filters pool.list. Every Label must match: a pool label
// exactly, or k=v for the label k:v (JOB-81). Empty lists every pool.
type PoolListParams struct {
	Label []string `json:"label,omitempty" short:"l" help:"Only pools with this label: a label, or k=v for k:v. Repeat to require several."`
}

// PoolShowParams names the pool whose merged sandbox and isolation to
// explain.
type PoolShowParams struct {
	Pool string `json:"pool" arg:"" help:"Pool name."`
}

// PoolShowResult is a pool with its merged sandbox and isolation, each
// entry with the level that set it (JOB-83): defaults, a label rule, the
// agent, the pool, or a profile applied at one of those.
type PoolShowResult struct {
	Pool      string               `json:"pool"`
	Agent     string               `json:"agent"`
	Project   string               `json:"project,omitempty"`
	Labels    []string             `json:"labels,omitempty"`
	Sandbox   []config.MergedEntry `json:"sandbox,omitempty"`
	Isolation []config.MergedEntry `json:"isolation,omitempty"`
}

// PoolScale is one ticket pool's scaling state. Target is the manual
// target from pool scale; nil means auto. Labels are the pool's labels
// with the instance:<name> and pack:<pack> ones a packs entry adds
// (JOB-81); Project is its project.
type PoolScale struct {
	Name     string   `json:"name"`
	Project  string   `json:"project,omitempty"`
	Labels   []string `json:"labels,omitempty"`
	Min      int      `json:"min"`
	Max      int      `json:"max"`
	Priority int      `json:"priority,omitempty"`
	Target   *int     `json:"target,omitempty"`
	Desired  int      `json:"desired"`
	Open     int      `json:"open"`
	Working  int      `json:"working"`
	Idle     int      `json:"idle"`
	Cordoned int      `json:"cordoned"`
	Drained  bool     `json:"drained,omitempty"`
	// Parked counts suspended single-use sessions waiting on a ticket
	// (max_tickets). They are not in Open and take no slot.
	Parked int `json:"parked,omitempty"`
}

// PoolScaleParams sets a pool's manual target, or with Auto returns it to
// demand-based scaling.
type PoolScaleParams struct {
	Pool   string `json:"pool"`
	Target *int   `json:"target,omitempty"`
	Auto   bool   `json:"auto,omitempty"`
}

// DrainResult lists drained pools after the call; "*" means all.
type DrainResult struct {
	Drained []string `json:"drained"`
}

// TriggerInfo is one configured trigger's state now.
type TriggerInfo struct {
	Name  string `json:"name"`
	Holds bool   `json:"holds"`          // would fire on the next tick
	Why   string `json:"why,omitempty"`  // first condition that does not hold
	Open  string `json:"open,omitempty"` // open ticket it created
	// Labels are the instance:<name> and pack:<pack> of the packs entry
	// that declares the trigger, for grouping (JOB-81).
	Labels    []string   `json:"labels,omitempty"`
	LastFired *time.Time `json:"last_fired,omitempty"`
	NextCron  *time.Time `json:"next_cron,omitempty"`
	// Findings are the scan keys a scan trigger would start runs for.
	Findings []string `json:"findings,omitempty"`
}

// RunStartParams starts a workflow run. Key, when set, dedups: an open run
// of the same workflow and key is returned instead of a new one.
type RunStartParams struct {
	Inputs   map[string]any    `json:"inputs,omitempty" kong:"-"`
	Workflow string            `json:"workflow" arg:"" help:"Workflow name from the config."`
	Vars     map[string]string `json:"vars,omitempty" name:"var" short:"v" help:"Workflow var, k=v (repeatable)."`
	Key      string            `json:"key,omitempty" short:"k" help:"Dedup key: returns the open run with this workflow and key instead of starting another."`
	Project  string            `json:"project,omitempty" help:"Project (default: the first step's pool project)."`
	// Title is the run's title. Empty: the title of the run's issue or PR
	// when the workflow has one, else "Run <workflow> <key>" (JOB-133).
	Title string `json:"title,omitempty" help:"Run title (default: the title of the run's issue or PR, else the workflow and key)."`
	// After lists tickets (often other runs) the first step waits on. The
	// edges are created with the steps, so no step is claimable before
	// them (#149). A repeated start with a key adds no edges.
	After []string `json:"after,omitempty" help:"Ticket or run id the first step waits on (repeatable); the edge is created with the run."`
	// Force skips the intake gate a workflow with a Linear issue var runs
	// first (`linear eligible`, JOB-69).
	Force bool `json:"force,omitempty" help:"Skip the intake gate: start a Linear issue's run even when linear eligible refuses it."`
	// RequestedBy is the person the run is for. A Desk user is always
	// its own requester; a session's run inherits its current ticket's.
	RequestedBy string `json:"requested_by,omitempty" name:"requested-by" help:"Person the run is for (admin socket; Desk users and sessions get theirs automatically)."`
}

// RunCancelParams cancels a run. Reason, when set, is added as a comment on
// the run before it is cancelled (JOB-201).
type RunCancelParams struct {
	ID     string `json:"id,omitempty" arg:"" help:"Run id."`
	Reason string `json:"reason,omitempty" short:"r" help:"Why the run is cancelled: added as a comment on the run before it is cancelled."`
}

// PRState values of RunResult.PRState.
const (
	PRNone        = "none"        // the lookup worked and found no PR
	PRUnavailable = "unavailable" // the lookup failed or its data is absent
	PRLinked      = "linked"      // at least one PR link
)

// RunResult is a run ticket and its steps in order.
type RunResult struct {
	Run   domain.Ticket   `json:"run"`
	Steps []domain.Ticket `json:"steps"`
	Links []string        `json:"links,omitempty"`
	// PRState is set by run.show: PRNone, PRUnavailable or PRLinked. Desk
	// shows a dash for none and a marker for unavailable (#1294).
	PRState string `json:"pr_state,omitempty"`
	// Existing is true when start returned an open run for the key.
	Existing bool `json:"existing,omitempty"`
	// Waits are steps held back by a full resource (#408).
	Waits []domain.ResourceWait `json:"waits,omitempty"`
}

// BatchStartParams starts one run per issue under a batch ticket (#169).
// Order holds "a>b" or "a>b>c" chains: b's first step waits on a's last.
// A repeated start with the same key returns the open batch.
type BatchStartParams struct {
	Key      string   `json:"key" short:"k" required:"" help:"Batch key: returns the open batch with this key instead of starting another."`
	Issues   []string `json:"issues" required:"" sep:"," help:"Issue numbers, comma separated (122,123,125)."`
	Order    []string `json:"order,omitempty" help:"Order chain a>b>c: b's first step waits on a's last (repeatable)."`
	Workflow string   `json:"workflow,omitempty" help:"Workflow each member runs (default pr-work)."` // default pr-work
	Project  string   `json:"project,omitempty" help:"Project (default: the workflow's)."`
}

// BatchResult is a batch ticket and its member runs in issue order.
type BatchResult struct {
	Batch domain.Ticket `json:"batch"`
	Runs  []RunResult   `json:"runs"`
	// Existing is true when start returned an open batch for the key.
	Existing bool `json:"existing,omitempty"`
	// Adopted lists runs that existed and were re-parented.
	Adopted []string `json:"adopted,omitempty"`
	// BlockedBy maps a member run id to the issues of other members whose
	// open steps block its current step (batch.show only).
	BlockedBy map[string][]string `json:"blocked_by,omitempty"`
}

// BatchListParams selects open batches.
type BatchListParams struct {
	Project string `json:"project,omitempty" help:"Project."`
	Limit   int    `json:"limit,omitempty" short:"n" help:"Max results (default 500)."`
}

// RunListParams selects runs. State is a domain.Run* value, or "open" for
// runs that are neither done nor cancelled.
type RunListParams struct {
	Project  string `json:"project,omitempty" help:"Project."`
	State    string `json:"state,omitempty" short:"s" enum:",open,running,needs_human,done,cancelled" default:"" help:"Run state; open is running and needs_human."`
	Workflow string `json:"workflow,omitempty" help:"Only runs of this workflow (exact name)."`
	Key      string `json:"key,omitempty" help:"Only runs with this key (exact), closed ones included."`
	Limit    int    `json:"limit,omitempty" short:"n" help:"Max results (default 500)."`
	// RequestedBy keeps runs started for this person (meta.requester.user).
	RequestedBy string `json:"requested_by,omitempty" name:"requested-by" help:"Only runs started for this person."`
}

// RunResumeParams reopens a run's step (default: its first unfinished
// step) with failures reset. Repin first moves a callback workflow run to
// the live callback manifest, for a run whose pin a deploy changed. It
// needs the admin socket.
type RunResumeParams struct {
	ID    string `json:"id" arg:"" help:"Run id."`
	Step  string `json:"step,omitempty" help:"Step id to reopen (default: the first step not closed done)."`
	Repin bool   `json:"repin,omitempty" help:"Move a callback workflow run to the live callback manifest first (admin socket): for 'hook manifest changed' after a deploy."`
}

// Resource slot methods (#407): a resource provider adds, removes and
// fails its slots; list shows slots and occupancy.
var (
	MethodResourceAdd       = register("resource.add", SlotParams{}, domain.Slot{})
	MethodResourceRemove    = register("resource.remove", SlotParams{}, domain.Slot{})
	MethodResourceUnhealthy = register("resource.unhealthy", SlotParams{}, SlotResult{})
	MethodResourceList      = register("resource.list", empty{}, ResourceListResult{})
)

// SlotParams names one slot of a provider resource.
type SlotParams struct {
	Resource string            `json:"resource" arg:"" help:"Resource name."`
	Slot     string            `json:"slot" arg:"" name:"id" help:"Slot id."`
	Env      map[string]string `json:"env,omitempty" kong:"-"`
	Reason   string            `json:"reason,omitempty" kong:"-"`
}

// SlotResult is resource.unhealthy: the slot and the ticket requeued.
type SlotResult struct {
	Slot     domain.Slot `json:"slot"`
	Requeued string      `json:"requeued,omitempty"`
}

// ResourceListResult is resource.list.
type ResourceListResult struct {
	Slots []domain.Slot        `json:"slots"`
	Use   []domain.ResourceUse `json:"use"`
}

// AutomationListParams selects durable hook invocations for the operator.
type AutomationListParams struct {
	Run     string `json:"run,omitempty" name:"run" help:"Filter by workflow run ticket ID."`
	Trigger string `json:"trigger,omitempty" help:"Filter by trigger name."`
	State   string `json:"state,omitempty" help:"Filter by invocation state."`
	Limit   int    `json:"limit,omitempty" help:"Maximum invocations to return." default:"50"`
}

// AutomationResult links an event snapshot to attempts, calls and planned actions.
type AutomationResult struct {
	Invocation store.Record   `json:"invocation"`
	Attempts   []store.Record `json:"attempts"`
	Calls      []store.Record `json:"calls"`
	Truncated  bool           `json:"truncated,omitempty"`
}
