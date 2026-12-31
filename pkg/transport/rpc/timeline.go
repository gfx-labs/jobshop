package rpc

import (
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// TraceParams selects the ticket to trace.
type TraceParams struct {
	ID    string `json:"id,omitempty" arg:"" optional:"" help:"Ticket id (default: the session's current ticket)."`
	Depth int    `json:"depth,omitempty" short:"d" help:"Levels of children to follow (default 5)."` // 0 means 5
}

// GraphParams selects a connected ticket graph, bounded by Limit (default 500, max 2000).
type GraphParams struct {
	ID    string `json:"id"`
	Limit int    `json:"limit,omitempty"`
	// Timeline adds the timeline of the same walk to ticket.graph, so a
	// caller that wants both walks the graph once (JOB-240).
	Timeline bool `json:"timeline,omitempty"`
}

// GraphRelation points from a dependent to its prerequisite, or a parent to its child.
type GraphRelation struct {
	From string `json:"from"`
	To   string `json:"to"`
	Kind string `json:"kind"` // blocks, waits_for, tracks, parent, created, or wait
	// The rest is set for kind wait (#1091): From is the parked ticket, To
	// a ticket or run, or a GraphExternal id.
	Type   string `json:"type,omitempty"`   // wait condition type, such as linear.state
	Reason string `json:"reason,omitempty"` // the wait's reason
	// State is waiting or met for a live wait, and invalidated, cleared,
	// met or ended for one that is over.
	State string    `json:"state,omitempty"`
	Since time.Time `json:"since,omitzero"` // when the wait was parked
}

// GraphExternal is something outside the ticket store that a wait names: a
// Linear issue, a PR, a tag, a deploy. URL is its canonical page, empty
// when it cannot be built (a Linear key with no known workspace).
type GraphExternal struct {
	ID    string    `json:"id"`
	Type  string    `json:"type"`
	Label string    `json:"label"`
	URL   string    `json:"url,omitempty"`
	At    time.Time `json:"at"` // the earliest wait on it, for placement on the time axis
}

// GraphNode carries a ticket and links found in its body and comments.
type GraphNode struct {
	domain.Ticket
	Links []string `json:"links,omitempty"`
}

// GraphResult contains each connected ticket once, including closed prerequisites.
// Root is the top ticket of the graph, found by climbing parent and created
// links from the requested ticket (JOB-190): the same for every member.
type GraphResult struct {
	Root string `json:"root"`
	// Requested is the ticket the call named (after a reference resolved).
	Requested string          `json:"requested"`
	Nodes     []GraphNode     `json:"nodes"`
	Relations []GraphRelation `json:"relations"`
	// External lists what wait relations point at outside the store.
	External  []GraphExternal `json:"external"`
	Truncated bool            `json:"truncated"`
	// Timeline is set when the call asked for it (GraphParams.Timeline).
	Timeline *TimelineResult `json:"timeline,omitempty"`
}

// Timeline segment states (#1103).
const (
	TimelineQueued   = "queued"   // open, not claimed
	TimelineWorking  = "working"  // claimed, or a run or batch in progress
	TimelineWaiting  = "waiting"  // parked on outside state (fields.wait)
	TimelineHuman    = "human"    // on hold for a person (needs-human, question, proposed, run needs_human)
	TimelineDeferred = "deferred" // released until a time, or waiting on a time
	TimelineRetry    = "retry"    // a claim that ended in a failed attempt
	TimelineUnknown  = "unknown"  // before the oldest history the store kept
)

// TimelineWait is one condition of a waiting segment. Target is a ticket
// or run id the condition waits on; URL is the canonical page of an
// outside target (empty when unknown).
type TimelineWait struct {
	Type   string `json:"type"`
	Label  string `json:"label,omitempty"`
	URL    string `json:"url,omitempty"`
	Target string `json:"target,omitempty"`
	State  string `json:"state,omitempty"` // waiting, met, invalidated, cleared or ended
}

// TimelineSegment is a span of one ticket's life in one state. A zero End
// means it is still going.
type TimelineSegment struct {
	State string    `json:"state"`
	Start time.Time `json:"start"`
	End   time.Time `json:"end,omitzero"`
	// Actor is the session holding the ticket in a working or retry span.
	Actor string `json:"actor,omitempty"`
	// Detail is the wait's reason, the label that put the ticket on hold,
	// or why a claim failed.
	Detail string `json:"detail,omitempty"`
	// Until is when a deferral ends.
	Until time.Time `json:"until,omitzero"`
	// Wait lists the conditions of a waiting or deferred span. Ended says
	// how a finished wait ended: met, invalidated, cleared or ended.
	Wait  []TimelineWait `json:"wait,omitempty"`
	Ended string         `json:"ended,omitempty"`
	// Turns lists the agent turns that started inside a working or retry
	// span, clipped to it (JOB-184). Nil means the claim has no turn rows
	// (history from before turns were recorded, an external session, a
	// step the controller runs): draw it as held without calling it idle.
	Turns []TimelineTurn `json:"turns,omitempty"`
}

// TimelineTurn is one agent turn on a claim. A zero End means the turn is
// running now: it is only set on the last turn of an open claim whose
// session is in a turn. Stop is the stop reason (end_turn, cancelled,
// error, ...), empty when the turn has no turn_end row.
type TimelineTurn struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end,omitzero"`
	Stop  string    `json:"stop,omitempty"`
}

// Timeline marker kinds.
const (
	MarkerComment = "comment"
	MarkerPR      = "pr"      // a PR opened (the step's "PR <url>" comment)
	MarkerMerged  = "merged"  // a github.pr wait for merged was met
	MarkerSession = "session" // another session took over
	MarkerEvent   = "event"   // a history row no bar shows: a label, a relationship, a handoff, a reopen, an edit
)

// TimelineMarker is a point on a ticket's bar. Label is one line: the first
// line of a comment, or what a history row did. Comment is the comment's id
// (comment and pr markers) and Seq the history row's (event markers), so the
// full text or the raw diff can be found in the ticket's own detail.
type TimelineMarker struct {
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"`
	Label   string    `json:"label,omitempty"`
	Actor   string    `json:"actor,omitempty"`
	URL     string    `json:"url,omitempty"`
	Comment int64     `json:"comment,omitempty"`
	Seq     int64     `json:"seq,omitempty"`
}

// TimelineRow is one ticket: a bar of segments. Rows come in tree order
// (a run, its steps, what they created) and Depth is the nesting.
type TimelineRow struct {
	ID         string        `json:"id"`
	Kind       domain.Kind   `json:"kind"`
	Title      string        `json:"title,omitempty"`
	Pool       string        `json:"pool,omitempty"`
	Status     domain.Status `json:"status"`
	Resolution string        `json:"resolution,omitempty"`
	Parent     string        `json:"parent,omitempty"`
	Depth      int           `json:"depth"`
	CreatedAt  time.Time     `json:"created_at"`
	// Started is the first claim, zero when it was never claimed.
	Started  time.Time `json:"started,omitzero"`
	ClosedAt time.Time `json:"closed_at,omitzero"`
	// Partial: the history is missing or compacted, so Segments cover
	// only part of the ticket's life (ephemeral tickets have none).
	Partial  bool              `json:"partial,omitempty"`
	Segments []TimelineSegment `json:"segments"`
	Markers  []TimelineMarker  `json:"markers"`
}

// Timeline arrow states. A blocking edge is met when the blocker closed
// before the blocked ticket started, blocking while the blocker is open
// and the blocked ticket has not started, and conflict when the blocked
// ticket started before the blocker closed.
const (
	ArrowMet      = "met"
	ArrowBlocking = "blocking"
	ArrowConflict = "conflict"
)

// TimelineArrow runs from the prerequisite to the ticket that depends on
// it. Kind is blocks, waits_for, tracks or wait (a wait on a ticket or
// run). Only blocks and waits_for are met, blocking or conflict; a wait
// carries the wait's own state.
type TimelineArrow struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Kind  string `json:"kind"`
	State string `json:"state,omitempty"`
}

// TimelineResult is a trace as bars on one time axis.
type TimelineResult struct {
	Root string `json:"root"`
	// Requested is the ticket the call named, as in GraphResult.
	Requested string          `json:"requested"`
	Rows      []TimelineRow   `json:"rows"`
	Arrows    []TimelineArrow `json:"arrows"`
	Truncated bool            `json:"truncated"`
}

// TraceNode is one ticket in a trace: how it came to be, what it links to
// and the tickets it led to.
type TraceNode struct {
	Kind       domain.Kind   `json:"kind"`
	CreatedAt  time.Time     `json:"created_at"`
	UpdatedAt  time.Time     `json:"updated_at"`
	ClosedAt   time.Time     `json:"closed_at,omitzero"`
	ID         string        `json:"id"`
	Title      string        `json:"title,omitempty"`
	Pool       string        `json:"pool,omitempty"`
	Status     domain.Status `json:"status"`
	Resolution string        `json:"resolution,omitempty"`
	CreatedBy  string        `json:"created_by,omitempty"`
	Trigger    string        `json:"trigger,omitempty"` // meta.trigger.name
	// Sessions that claimed the ticket, oldest first.
	Holders []string `json:"holders,omitempty"`
	// Holder is the session holding the ticket now (JOB-54).
	Holder string `json:"holder,omitempty"`
	// Session is the holder's display name and busy state, filled by
	// Desk (JOB-54); the controller leaves it empty.
	Session *HolderInfo   `json:"session,omitempty"`
	Edges   []domain.Edge `json:"edges,omitempty"`
	// GitHub issue and PR URLs found in the body and comments.
	Links    []string    `json:"links,omitempty"`
	Children []TraceNode `json:"children,omitempty"`
}

// HolderInfo is what Desk shows for the session holding a ticket
// (JOB-54): its label, pool, model and whether a turn runs.
type HolderInfo struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name,omitempty"`
	Pool        string `json:"pool,omitempty"`
	Model       string `json:"model,omitempty"`
	Alive       bool   `json:"alive,omitempty"`
	// HostLost: the session was driven by the controller and its host is
	// gone (JOB-184). False for an external session, which has no host.
	HostLost bool `json:"host_lost,omitempty"`
	SessionActivity
}
