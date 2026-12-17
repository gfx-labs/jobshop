package rpc

import (
	"encoding/json"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// CreateParams creates a ticket. Project defaults to the caller's project.
type CreateParams struct {
	Project  string          `json:"project,omitempty"`
	Kind     domain.Kind     `json:"kind,omitempty"` // default task
	Title    string          `json:"title"`
	Body     string          `json:"body,omitempty"`
	Priority *int            `json:"priority,omitempty"`
	Pool     string          `json:"pool,omitempty"`
	Holder   string          `json:"holder,omitempty"`
	ParentID string          `json:"parent_id,omitempty"`
	Labels   []string        `json:"labels,omitempty"`
	Fields   json.RawMessage `json:"fields,omitempty"`
	Meta     json.RawMessage `json:"meta,omitempty"`
	// Force pre-assigns to a cordoned session (#281).
	Force bool `json:"force,omitempty"`
}

// IDParams names one ticket. An empty ID in a session scope means the
// session's current ticket.
type IDParams struct {
	ID string `json:"id,omitempty" arg:"" help:"${id_help}"`
}

// ShowResult is a ticket with its relations and timeline.
type ShowResult struct {
	Ticket   domain.Ticket        `json:"ticket"`
	Edges    []domain.Edge        `json:"edges"`
	Comments []domain.Comment     `json:"comments"`
	History  []store.HistoryEntry `json:"history"`
}

// ListParams filters tickets.
type ListParams struct {
	// Query matches literal case-insensitive terms in id, title, body, fields and metadata.
	Query    string        `json:"query,omitempty" kong:"-"`
	Project  string        `json:"project,omitempty" help:"Project."`
	Kind     domain.Kind   `json:"kind,omitempty" placeholder:"STRING" help:"Kind."`
	Status   domain.Status `json:"status,omitempty" short:"s" enum:",open,in_progress,closed" default:"" help:"Status."`
	Pool     string        `json:"pool,omitempty" help:"Pool."`
	Holder   string        `json:"holder,omitempty" help:"Holder session id."`
	ParentID string        `json:"parent_id,omitempty" name:"parent" help:"Parent ticket id."`
	Label    string        `json:"label,omitempty" short:"l" help:"Label."`
	// Meta matches "pack.key" to a string value, all required, at most
	// store.MaxMetaFilters (#541). A plugin keeps state in meta.<plugin>
	// and lists it back with this.
	Meta map[string]string `json:"meta,omitempty" kong:"-"`
	// Workflow and State match fields.workflow and fields.state (runs).
	Workflow string `json:"workflow,omitempty" kong:"-"`
	State    string `json:"state,omitempty" kong:"-"`
	// Run lists a run's steps (its children); same as ParentID.
	Run string `json:"run,omitempty" kong:"-"`
	// Order is "priority" (default) or "newest". Newest is the old form.
	Order string `json:"order,omitempty" kong:"-"`
	// Since keeps tickets updated at or after it (RFC 3339).
	Since time.Time `json:"since,omitzero" kong:"-"`
	// After is a cursor: the id of the last ticket of the previous page.
	After string `json:"after,omitempty" kong:"-"`
	// Newest lists the most recently created first.
	Newest bool `json:"newest,omitempty" kong:"-"`
	// Report matches tickets whose last worker report has this state (#186).
	Report string `json:"report,omitempty" help:"Last worker report state (progress, waiting, ready, blocked, failed, dropped)."`
	Limit  int    `json:"limit,omitempty" short:"n" help:"Max results (default 500)."`
	// Orphaned lists open, unclaimed tickets with no pool or a pool not in
	// the loaded config. Other filters except Project and Limit are ignored.
	Orphaned bool `json:"orphaned,omitempty" help:"Only open, unclaimed tickets with no pool or a pool not in the config."`
}

// ReadyParams selects the ready frontier.
type ReadyParams struct {
	Project string `json:"project,omitempty" help:"Project."`
	Pool    string `json:"pool,omitempty" help:"Pool."`
	Limit   int    `json:"limit,omitempty" short:"n" help:"Max results."`
}

// UpdateParams changes a ticket. Nil fields are unchanged.
type UpdateParams struct {
	ID         string          `json:"id"`
	Title      *string         `json:"title,omitempty"`
	Body       *string         `json:"body,omitempty"`
	Priority   *int            `json:"priority,omitempty"`
	Pool       *string         `json:"pool,omitempty"`
	Holder     *string         `json:"holder,omitempty"`
	DeferUntil *time.Time      `json:"defer_until,omitempty"`
	Fields     json.RawMessage `json:"fields,omitempty"`
	Meta       json.RawMessage `json:"meta,omitempty"`
	IfRevision int64           `json:"if_revision,omitempty"`
	// Force pre-assigns to a cordoned session, which otherwise refuses
	// new work (#281).
	Force bool `json:"force,omitempty"`
}

// UpsertParams creates or updates the open ticket with Key, or closes it
// (#577). Outside tools use it to report a problem once and clear it
// when it is gone, e.g. a deploy wrapper's deploy:rollback.
type UpsertParams struct {
	Key     string   `json:"key"`
	Project string   `json:"project,omitempty"`
	Title   string   `json:"title,omitempty"`
	Body    string   `json:"body,omitempty"`
	Pool    string   `json:"pool,omitempty"`
	Labels  []string `json:"labels,omitempty"`
	// Close closes the open ticket with Key, if any, with Resolution
	// (default done). Title and Body then go in a closing comment when set.
	Close      bool   `json:"close,omitempty"`
	Resolution string `json:"resolution,omitempty"`
}

// UpsertResult is the ticket and what happened: created, updated,
// unchanged, closed or none (Close with no open ticket).
type UpsertResult struct {
	Op     string         `json:"op"`
	Ticket *domain.Ticket `json:"ticket,omitempty"`
}

// CloseParams closes a ticket. In a session scope the session must hold it.
type CloseParams struct {
	Output     map[string]any `json:"output,omitempty"`
	ID         string         `json:"id,omitempty"`
	Resolution string         `json:"resolution,omitempty"` // default "done"
	// Outcome is a step's result word (approve, reject, ...), stored in
	// its fields for later steps' when conditions (#385). Steps only.
	Outcome string `json:"outcome,omitempty"`
	// Comment is added to the ticket before it closes. Resolution
	// request_changes requires it: the findings that reach the reopened
	// step (JOB-98).
	Comment string `json:"comment,omitempty"`
}

// CommentParams adds a comment.
type CommentParams struct {
	ID   string `json:"id,omitempty"`
	Body string `json:"body"`
}

// EdgeParams adds or removes an edge.
type EdgeParams struct {
	From string          `json:"from" arg:"" help:"Dependent ticket."`
	To   string          `json:"to" arg:"" help:"Ticket it depends on."`
	Kind domain.EdgeKind `json:"kind" default:"blocks" enum:"blocks,waits_for,tracks" help:"Edge kind."`
}

// LabelParams adds or removes a label.
type LabelParams struct {
	ID    string `json:"id" arg:"" help:"Ticket id."`
	Label string `json:"label" arg:"" help:"Label."`
}

// ClaimParams claims a ticket: ID for a specific one, else the next one.
// Holder and Pool are fixed by a session scope; admin callers must set Holder.
type ClaimParams struct {
	ID      string `json:"id,omitempty" arg:"" optional:"" help:"Ticket id. Omit with --next."`
	Project string `json:"project,omitempty" help:"Project (admin)."`
	Pool    string `json:"pool,omitempty" help:"Pool (default: the session's pool)."`
	Holder  string `json:"holder,omitempty" help:"Holder (admin only)."`
}

// ClaimResult is the claimed ticket and its fence.
type ClaimResult struct {
	Ticket domain.Ticket `json:"ticket"`
	Claim  store.Claim   `json:"claim"`
}

// SubscribeParams makes a ticket (default: the session's current one)
// follow a GitHub issue or PR thread (#187).
type SubscribeParams struct {
	ID     string `json:"id,omitempty"`
	Repo   string `json:"repo"`
	Number int    `json:"number"`
	PR     bool   `json:"pr,omitempty"`
}

// HandoffParams moves a ticket to another pool, releasing its holder and
// adding Note as a comment, in one transaction (#492).
type HandoffParams struct {
	ID   string `json:"id,omitempty" arg:"" optional:"" help:"Ticket id (default: the session's current ticket)."`
	Pool string `json:"pool" name:"to" required:"" help:"Pool to move the ticket to."`
	Note string `json:"note,omitempty" short:"r" aliases:"reason" help:"Comment to add for the next holder."`
}

// ReleaseParams releases a held ticket.
type ReleaseParams struct {
	ID     string `json:"id,omitempty"`
	Reason string `json:"reason,omitempty"`
	// Until defers the ticket; such a release is not a step failure.
	Until *time.Time `json:"until,omitempty"`
	// TimeWait: the deferral is a real timer. Without it a reason that
	// names CI, a PR, a deploy, a tag or a merge is refused (JOB-11).
	TimeWait bool `json:"time_wait,omitempty"`
}

// RecallParams is a recall search (#265). Sessions always search their own
// project; admin may set Project or leave it empty for all.
type RecallParams struct {
	Query    string `json:"query"`
	Limit    int    `json:"limit,omitempty"`
	Project  string `json:"project,omitempty"`
	Kind     string `json:"kind,omitempty"` // comment, journal or learning
	TicketID string `json:"ticket_id,omitempty"`
}

// Report states (#186). failed and dropped record why before the worker
// closes the ticket; report does not close.
const (
	ReportProgress = "progress"
	ReportWaiting  = "waiting"
	ReportReady    = "ready"
	ReportBlocked  = "blocked"
	ReportFailed   = "failed"
	ReportDropped  = "dropped"
)

// ReportStates lists the valid report states.
var ReportStates = []string{ReportProgress, ReportWaiting, ReportReady, ReportBlocked, ReportFailed, ReportDropped}

// ReportParams records a worker's state on a ticket it holds (meta.report).
type ReportParams struct {
	ID    string `json:"id,omitempty"`
	State string `json:"state"`
	Note  string `json:"note,omitempty"`
	// Question files a needs-human question whose answer is delivered to
	// the reporting session.
	Question string `json:"question,omitempty"`
	// Context (markdown) says what the asker was doing, what it found,
	// why it cannot decide and what each answer leads to (JOB-101). The
	// CLI requires it with a question; the controller adds links and
	// recent comments.
	Context string `json:"context,omitempty"`
	// Options are suggested answers, at most MaxQuestionOptions. Their
	// IDs are assigned 1..n in order.
	Options []domain.QuestionOption `json:"options,omitempty"`
	// Until (waiting only) releases the ticket deferred until then.
	Until *time.Time `json:"until,omitempty"`
	// Wait (waiting with a question) parks the ticket on its new question,
	// as `wait add question:id=<q> --resume` (JOB-202).
	Wait bool `json:"wait,omitempty"`
}

// ReportResult is the reported ticket and the question filed, if any.
type ReportResult struct {
	Ticket   domain.Ticket  `json:"ticket"`
	Question *domain.Ticket `json:"question,omitempty"`
}

// AnswerParams answers a question ticket (admin).
type AnswerParams struct {
	ID   string `json:"id" arg:"" name:"question" help:"Question ticket id."`
	Text string `json:"text,omitempty" arg:"" optional:"" help:"Answer text, or with --option a note. Use - to read stdin."`
	// Option picks one of the question's options (1..n); Text is then an
	// optional note. Without Option, Text is required.
	Option int    `json:"option,omitempty" placeholder:"N" help:"Pick the question's option N (1-based); the asking session gets the option's title and description, plus the note."`
	From   string `json:"from,omitempty" kong:"-"` // who answered, e.g. a chat sender; default the caller
}

// AnswerResult is the closed question and the message to the asking
// session (nil when that session has ended).
type AnswerResult struct {
	Question domain.Ticket  `json:"question"`
	Message  *domain.Ticket `json:"message,omitempty"`
}

// WriteKeyParams claims or finishes an idempotency key for a tracker
// write (#280). Claim needs Key and Op; Finish needs Key and Result. The
// result of both is the stored store.WriteKey. Keys are namespaced by
// project, so two projects may use the same key.
type WriteKeyParams struct {
	Key    string `json:"key"`
	Op     string `json:"op,omitempty"`
	Result string `json:"result,omitempty"`
}

// Waits (#381).
var (
	MethodWaitAdd   = register("wait.add", WaitAddParams{}, domain.Ticket{})
	MethodWaitList  = register("wait.list", WaitListParams{}, []WaitItem{})
	MethodWaitClear = register("wait.clear", WaitClearParams{}, domain.Ticket{})
	// AttentionWait is a wait past its timeout.
	AttentionWait = "wait"
)

// WaitAddParams parks a ticket (default: the session's current one)
// until the conditions hold. A held ticket is released without counting
// a step failure.
type WaitAddParams struct {
	ID      string            `json:"id,omitempty"`
	Conds   []domain.WaitCond `json:"conds"`
	Any     bool              `json:"any,omitempty"`
	Reason  string            `json:"reason"`
	Owner   string            `json:"owner,omitempty"`
	Resume  bool              `json:"resume,omitempty"`
	Timeout *time.Time        `json:"timeout,omitempty"`
}

// WaitListParams lists waiting tickets; Project empty is all (admin) or
// the session's.
type WaitListParams struct {
	Project string `json:"project,omitempty" short:"p" help:"Project (admin; default all)."`
}

// WaitItem is one waiting ticket.
type WaitItem struct {
	ID      string      `json:"id"`
	Project string      `json:"project"`
	Title   string      `json:"title"`
	Wait    domain.Wait `json:"wait"`
}

// WaitClearParams removes a ticket's wait; the ticket becomes ready.
type WaitClearParams struct {
	ID     string `json:"id,omitempty" arg:"" help:"Ticket id."`
	Reason string `json:"reason,omitempty" short:"r" help:"Why the wait is cleared."`
}

// Artifact methods (#508): deliverables a human reads and acks in Desk.
var (
	MethodArtifactDeliver = register("artifact.deliver", ArtifactDeliverParams{}, Artifact{})
	MethodArtifactList    = register("artifact.list", ArtifactListParams{}, []Artifact{})
	MethodArtifactShow    = register("artifact.show", IDParams{}, ArtifactShowResult{})
	MethodArtifactAck     = register("artifact.ack", ArtifactAckParams{}, Artifact{})
)

// ArtifactDeliverParams is artifact.deliver. Files are absolute paths
// inside the session's dir or worktree; the controller copies them.
type ArtifactDeliverParams struct {
	Title  string   `json:"title"`
	Body   string   `json:"body"`
	Files  []string `json:"files,omitempty"`
	Ticket string   `json:"ticket,omitempty"` // source; default the session's held ticket
}

// ArtifactFile is one attachment in meta.artifact.files.
type ArtifactFile struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	Type   string `json:"type,omitempty"`
	Pruned bool   `json:"pruned,omitempty"`
}

// ArtifactMeta is meta.artifact on an artifact ticket.
type ArtifactMeta struct {
	Ticket  string         `json:"ticket,omitempty"`
	Run     string         `json:"run,omitempty"`
	Trigger string         `json:"trigger,omitempty"`
	Pool    string         `json:"pool,omitempty"`
	Session string         `json:"session,omitempty"`
	Files   []ArtifactFile `json:"files,omitempty"`
}

// ArtifactListParams filters artifact.list.
type ArtifactListParams struct {
	Unread  bool   `json:"unread,omitempty" help:"Only unread (open) artifacts."`
	Trigger string `json:"trigger,omitempty" help:"Only artifacts from this trigger."`
	Pool    string `json:"pool,omitempty" help:"Only artifacts from this pool."`
	Limit   int    `json:"limit,omitempty" kong:"-"`
}

// Artifact is one artifact ticket with its parsed meta.
type Artifact struct {
	Ticket domain.Ticket `json:"ticket"`
	Meta   ArtifactMeta  `json:"artifact"`
	Read   bool          `json:"read"`
}

// ArtifactShowResult is artifact.show: the artifact, its comments and
// history, and the attachment dir (admin only; Desk serves files from it).
type ArtifactShowResult struct {
	Artifact
	Comments []domain.Comment     `json:"comments"`
	History  []store.HistoryEntry `json:"history"`
	Dir      string               `json:"dir,omitempty"`
}

// ArtifactAckParams is artifact.ack.
type ArtifactAckParams struct {
	ID   string `json:"id" arg:"" help:"Artifact ticket id."`
	Note string `json:"note,omitempty" short:"n" help:"Note, added as a comment."`
}
