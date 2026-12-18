package rpc

import (
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Attention item kinds (#185).
const (
	AttentionRun        = "run"         // run in needs_human with no open escalation ticket
	AttentionTicket     = "ticket"      // open ticket labeled needs-human (escalations, pool quarantines)
	AttentionQuestion   = "question"    // open ticket labeled question: a worker asks a human
	AttentionPool       = "pool"        // quarantined pool with no open escalation
	AttentionOutage     = "outage"      // identity the host cannot get credentials for: its pools wait (JOB-194)
	AttentionConfig     = "config"      // controller serves its last good config: a live pack failed to load (#227)
	AttentionResource   = "resource"    // step waiting on a full resource past attention.resource_wait (#408)
	AttentionIngest     = "ingest"      // no live external ingest worker, or an admission backlog (#443)
	AttentionDecision   = "decision"    // open ticket labeled proposed: a planner-proposed target to approve (#488)
	AttentionStale      = "stale"       // open ticket no pool will claim, older than attention.orphan_age (#495)
	AttentionJournalLag = "journal-lag" // journal shipping is behind journal.lag_max (#530)
	// AttentionConfigInvalid: a change the config watcher saw failed to
	// load; the running config stays (#533).
	AttentionConfigInvalid = "config-invalid"
)

// AttentionItem is one thing waiting on a human.
type AttentionItem struct {
	Kind    string    `json:"kind"`
	ID      string    `json:"id"` // ticket id or pool name
	Project string    `json:"project,omitempty"`
	Title   string    `json:"title"`
	Since   time.Time `json:"since"`
	// Repo and Ref are meta.github's repo and issue or PR, or
	// meta.linear's issue key, when set. URL links to Ref.
	Repo string `json:"repo,omitempty"`
	Ref  string `json:"ref,omitempty"`
	URL  string `json:"url,omitempty"`
	// Owner is who must act, for a wait past its timeout (#381).
	Owner string `json:"owner,omitempty"`
	// Summary is a short line or two for the row (#607):
	// meta.desk.attention_summary when set (the pre-started chat's first
	// reply), else the ticket body or wait reason.
	Summary string `json:"summary,omitempty"`
	// Context and Options are a question's meta.question context
	// (markdown) and suggested answers (JOB-101).
	Context string                  `json:"context,omitempty"`
	Options []domain.QuestionOption `json:"options,omitempty"`
}

// Desk controller methods keep mutations independent of the browser.
var (
	MethodAttentionAnswer = register("attention.answer", AttentionAnswerParams{}, AttentionChatResult{})
	MethodChatManage      = register("chat.manage", ChatManageParams{}, SessionInfo{})
	MethodDeskCommand     = register("desk.command", DeskCommandParams{}, Event{})
	MethodSystemStatus    = register("system.status", empty{}, SystemStatus{})
)

// SystemStatus reports completed supervisor pass timings.
type SystemStatus struct {
	LastTick    time.Time          `json:"last_tick,omitzero"`
	TickSeconds float64            `json:"tick_seconds"`
	Steps       map[string]float64 `json:"steps"`
	P95Seconds  float64            `json:"p95_seconds"`
	Samples     int                `json:"samples"`
}

// AttentionAnswerParams chooses one current human action with an optional note.
type AttentionAnswerParams struct {
	ExpectedTitle string `json:"expected_title,omitempty"`
	Kind          string `json:"kind"`
	ID            string `json:"id"`
	Option        int    `json:"option"`
	Note          string `json:"note,omitempty"`
}

// ChatManageParams changes a Desk, escalation or attention chat's lifecycle.
type ChatManageParams struct {
	Attachments   []AttachmentContent    `json:"attachments,omitempty"`
	Action        string                 `json:"action"`
	ID            string                 `json:"id,omitempty"`
	Pool          string                 `json:"pool,omitempty"`
	Key           string                 `json:"key,omitempty"`
	Name          string                 `json:"name,omitempty"`
	Text          string                 `json:"text,omitempty"`
	Context       string                 `json:"context,omitempty"`
	Prompt        string                 `json:"prompt,omitempty"`
	ReplyMode     string                 `json:"reply_mode,omitempty"`
	ParentSession string                 `json:"parent_session,omitempty"`
	RootSeq       int64                  `json:"root_seq,omitempty"`
	RootMessage   string                 `json:"root_message,omitempty"`
	Binding       *RoomBindingPutParams  `json:"binding,omitempty"`
	Bindings      []RoomBindingPutParams `json:"bindings,omitempty"`
}

// AttachmentContent carries a file on send; Data is base64 in JSON.
type AttachmentContent struct {
	Name     string `json:"name"`
	MimeType string `json:"mime_type"`
	Data     []byte `json:"data"`
}

// MaxAttachmentBytes bounds the total decoded files in one message.
const MaxAttachmentBytes = 8 << 20

// DeskCommandParams is a view-only command for one named chat.
type DeskCommandParams struct {
	Session string            `json:"session,omitempty"`
	Action  string            `json:"action"`
	Args    map[string]string `json:"args,omitempty"`
}

// AttentionResult lists what waits on a human, oldest first. Empty when
// healthy.
type AttentionResult struct {
	Items []AttentionItem `json:"items"`
}

// MethodAttentionChat is the chat that resolves an attention item (#606):
// the escalation chat, a chat pre-started when the item arrived, or one
// started now. Desk, gateways and digests share it.
var MethodAttentionChat = register("attention.chat", AttentionChatParams{}, AttentionChatResult{})

// AttentionChatParams names the item. Title and Why fill the context
// prompt when the chat is started by this call.
type AttentionChatParams struct {
	Kind  string `json:"kind"`
	ID    string `json:"id"`
	Title string `json:"title,omitempty"`
	Why   string `json:"why,omitempty"`
}

// AttentionChatResult is the item's chat. Started is set when this call
// started it; a pre-started or escalation chat is only attached to.
type AttentionChatResult struct {
	Kind    string `json:"kind"`
	ID      string `json:"id"`
	Key     string `json:"key"`
	Session string `json:"session"`
	Pool    string `json:"pool"`
	Started bool   `json:"started,omitempty"`
}

// IncidentsParams selects the report window. Zero Since means 24h.
type IncidentsParams struct {
	Since time.Duration `json:"since,omitempty" default:"24h" help:"How far back to look. Log lines go back to the controller start at most."`
}

// IncidentsResult is the evidence for a planner reliability pass: grouped
// controller WARN/ERROR lines (since the controller started, at most),
// sessions that ended crashed or stuck, and steps with failed attempts.
type IncidentsResult struct {
	Since    time.Time         `json:"since"`
	Logs     []LogGroup        `json:"logs"`
	Sessions []SessionIncident `json:"sessions"`
	Steps    []StepIncident    `json:"steps"`
}

// LogGroup is the controller log lines with one level and message.
type LogGroup struct {
	Level   string            `json:"level"`
	Message string            `json:"message"`
	Count   int               `json:"count"`
	First   time.Time         `json:"first"`
	Last    time.Time         `json:"last"`
	Sample  map[string]string `json:"sample,omitempty"` // attrs of the last line
}

// SessionIncident is a session that ended crashed or stuck.
type SessionIncident struct {
	ID         string    `json:"id"`
	Pool       string    `json:"pool,omitempty"`
	Resolution string    `json:"resolution"`
	ClosedAt   time.Time `json:"closed_at"`
	Reason     string    `json:"reason,omitempty"`
}

// StepIncident is a run step with at least one failed attempt.
type StepIncident struct {
	ID         string        `json:"id"`
	Run        string        `json:"run"`
	Step       string        `json:"step"`
	Title      string        `json:"title,omitempty"`
	Status     domain.Status `json:"status"`
	Resolution string        `json:"resolution,omitempty"`
	Failures   int           `json:"failures"`
	Retries    int           `json:"retries"`
	LastError  string        `json:"last_error,omitempty"` // last comment
}

// Decisions (#603): a planner proposal (a ticket labeled proposed with
// meta.github naming the proposal issue) is approved, rejected or
// dismissed through one method, shared by Desk, gateways and sessions.
var (
	MethodDecisionResolve = register("decision.resolve", DecisionResolveParams{}, DecisionResolveResult{})
	// MethodTicketUndefer clears a ticket's defer_until. Sessions need
	// the pool admin grant ticket-undefer.
	MethodTicketUndefer = register("ticket.undefer", IDParams{}, domain.Ticket{})

	DecisionApprove = "approve"
	DecisionReject  = "reject"
	DecisionDismiss = "dismiss"
)

// DecisionResolveParams acts on decision ticket ID. Action is approve,
// reject or dismiss; Note goes into the GitHub comment and the ticket.
type DecisionResolveParams struct {
	ID     string `json:"id"`
	Action string `json:"action"`
	Note   string `json:"note,omitempty"`
}

// DecisionResolveResult is the closed decision ticket and the tickets
// whose deferral was cleared.
type DecisionResolveResult struct {
	Ticket     domain.Ticket `json:"ticket"`
	Undeferred []string      `json:"undeferred,omitempty"`
}

// MethodDeskConfig is an internal admin read for Desk, never available through the generic HTTP proxy.
var MethodDeskConfig = register("desk.config", empty{}, config.Desk{})

// FillHolders enriches only requested holders, leaving unknown IDs intact.
func FillHolders(out map[string]HolderInfo, list []SessionInfo) map[string]HolderInfo {
	for _, si := range list {
		if _, ok := out[si.ID]; !ok {
			continue
		}
		h := HolderInfo{
			ID: si.ID, DisplayName: si.DisplayName, Model: si.Model, Alive: si.Alive,
			SessionActivity: si.SessionActivity,
		}
		if si.Ticket != nil {
			h.Pool = si.Ticket.Pool
		}
		// A controller-driven session whose host died. An external session
		// never had a host (no pid, no exit file): nothing is known of it.
		h.HostLost = !si.Alive && (si.HostPid != 0 || si.Exit != "")
		out[si.ID] = h
	}
	return out
}
