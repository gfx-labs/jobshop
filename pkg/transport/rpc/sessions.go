package rpc

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/acphost/pkg/cgroup"
	"github.com/gfx-labs/acphost/pkg/sandbox"
	"github.com/gfx-labs/acphost/pkg/userns"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// SessionNewParams creates a session ticket and its CLI socket. With a
// configured agent the controller starts and drives it; otherwise the
// session is external (the caller runs an agent with JOBSHOP_SOCKET).
type SessionNewParams struct {
	Project string `json:"project,omitempty"`
	Pool    string `json:"pool,omitempty"`
	Agent   string `json:"agent,omitempty"` // default: the pool's agent
	Key     string `json:"key,omitempty"`
	Title   string `json:"title,omitempty"`
	// DisplayName labels the session in lists (#626); not unique.
	DisplayName string `json:"display_name,omitempty"`
	// Repo is the owner/name key of a pool keyed by repo (JOB-207): the
	// session claims only that repo's tickets and works in its checkout.
	// Empty starts a default session. Needs Pool, whose repos has the key.
	Repo string `json:"repo,omitempty"`
}

// SessionNewResult names the new session and where its socket is.
type SessionNewResult struct {
	Ticket domain.Ticket `json:"ticket"`
	Socket string        `json:"socket"`
}

// SessionListParams selects sessions. All includes closed session tickets.
// State keeps only sessions with that resolution (for example "crashed"),
// and Since only sessions closed within that duration. Either one selects
// closed sessions only and leaves orphan hosts out, so the result is
// evidence about ended sessions alone.
type SessionListParams struct {
	All   bool          `json:"all,omitempty" help:"Include closed sessions."`
	State string        `json:"state,omitempty" help:"Only closed sessions with this resolution (e.g. crashed)."`
	Since time.Duration `json:"since,omitempty" help:"Only sessions closed within this long (e.g. 24h)."`
}

// SessionRestartParams restarts one session's host. Without Now a busy
// session restarts after its current turn; Now cancels the turn.
type SessionRestartParams struct {
	ID  string `json:"id" arg:"" help:"Session id."`
	Now bool   `json:"now,omitempty" help:"Cancel the running turn instead of waiting for it to end."`
}

// SessionSandboxParams names the session whose sandbox to show.
type SessionSandboxParams struct {
	ID string `json:"id" arg:"" help:"Session id."`
}

// SessionSandboxResult is the sandbox the session's next spawn would get.
// Sandbox is nil when its pool is not sandboxed. Error is set when the
// bwrap argv cannot be built (bwrap missing, a mount source missing).
type SessionSandboxResult struct {
	Session string           `json:"session"`
	Pool    string           `json:"pool"`
	Sandbox *sandbox.Sandbox `json:"sandbox,omitempty"`
	Argv    []string         `json:"argv,omitempty"`
	Error   string           `json:"error,omitempty"`
	// User and Cgroup are the pool's isolation (#388); CgroupPath is the
	// session's cgroup directory.
	User       *userns.User   `json:"user,omitempty"`
	Cgroup     *cgroup.Cgroup `json:"cgroup,omitempty"`
	CgroupPath string         `json:"cgroup_path,omitempty"`
	// Slot is the session's per-session id slot (#540).
	Slot *int `json:"slot,omitempty"`
}

// SessionPromptParams names the session whose next prompt to show.
type SessionPromptParams struct {
	ID     string `json:"id" arg:"" help:"Session id."`
	Sender string `json:"sender,omitempty" help:"Preview a message turn as this sender (Desk user or actor)."`
}

// PromptPart is one labeled piece of a prompt. Source is "pool",
// "rule:<name>", "ticket" or "messages".
type PromptPart struct {
	Source string `json:"source"`
	Text   string `json:"text"`
	// Status, on rule parts, says why the part is or is not sent (#397):
	// new, changed, always, removed, or unchanged (skipped: the session
	// already holds this text).
	Status string `json:"status,omitempty"`
}

// SessionPromptResult is the prompt the session's next turn would get,
// in order, with each part labeled. Turn is "ticket" or "message";
// Ticket is the ticket it held or would claim. Text is the parts
// rendered under "=== <source> ===" lines.
type SessionPromptResult struct {
	Session string       `json:"session"`
	Turn    string       `json:"turn"`
	Ticket  string       `json:"ticket,omitempty"`
	Rules   []string     `json:"rules"`
	Parts   []PromptPart `json:"parts"`
	Text    string       `json:"text"`
}

// SessionRestartResult reports the host that will be replaced.
type SessionRestartResult struct {
	ID      string `json:"id"`
	HostPid int    `json:"host_pid,omitempty"`
	Now     bool   `json:"now,omitempty"`
}

// SessionInfo is a session ticket joined with the live state of its
// session directory. Ticket is nil for an orphan: a directory with a live
// host but no open session ticket.
type SessionInfo struct {
	ID string `json:"id"`
	// DisplayName is the session's label (#626): its own, or a default
	// from pool and ticket titles. Not unique.
	DisplayName string         `json:"display_name,omitempty"`
	Ticket      *domain.Ticket `json:"ticket,omitempty"`
	Orphan      bool           `json:"orphan,omitempty"`
	Alive       bool           `json:"alive"`
	HostPid     int            `json:"host_pid,omitempty"`
	AgentPid    int            `json:"agent_pid,omitempty"` // known once a driver connected
	Current     string         `json:"current,omitempty"`   // ticket the session holds
	Seq         int64          `json:"seq,omitempty"`       // last journal sequence number
	SeqTime     *time.Time     `json:"seq_time,omitempty"`
	Exit        string         `json:"exit,omitempty"`    // exit.json reason, for dead hosts
	Drained     bool           `json:"drained,omitempty"` // takes no new tickets
	// Cordon is the session's cordon reason (scale, manual, drain), empty
	// while in rotation (#281).
	Cordon string `json:"cordon,omitempty"`
	// Suspended: the host is stopped and the session takes no pool or host
	// slot (JOB-189). Parked names the ticket a single-use session waits on.
	Suspended bool   `json:"suspended,omitempty"`
	Parked    string `json:"parked,omitempty"`
	// Crashes counts unplanned host restarts in the crash window.
	Crashes int `json:"crashes,omitempty"`
	// BackoffUntil is set while the session waits out a provider rate limit.
	BackoffUntil *time.Time `json:"backoff_until,omitempty"`
	// Model and Effort are the agent's current values (#304); Override is
	// the session's `session config` override, if any.
	Model    string            `json:"model,omitempty"`
	Effort   string            `json:"effort,omitempty"`
	Override map[string]string `json:"override,omitempty"`
	SessionActivity
}

// SessionActivity is the live turn, tool and agent metadata shared by
// SessionInfo and HolderInfo (JOB-54).
type SessionActivity struct {
	// Busy is set while the controller runs a turn on the session;
	// Tool is the title of its running tool call, if any (JOB-54).
	Busy bool   `json:"busy,omitempty"`
	Tool string `json:"tool,omitempty"`
	// ToolTarget and ToolIntent describe the running tool call, as
	// ToolSummary does.
	ToolTarget string `json:"tool_target,omitempty"`
	ToolIntent string `json:"tool_intent,omitempty"`
	// Agent is the agent's own name and version from initialize, once
	// a host connected.
	Agent *AgentInfo `json:"agent,omitempty"`
}

// SessionReapParams cleans up session leftovers. Hosts with no open session
// ticket are always stopped. Closed removes the directories (and git
// worktrees) of sessions closed more than OlderThan ago. DryRun reports
// without acting.
type SessionReapParams struct {
	Closed    bool          `json:"closed,omitempty" help:"Also delete directories (and worktrees) of closed sessions."`
	OlderThan time.Duration `json:"older_than,omitempty" default:"24h" help:"With --closed, only sessions closed longer ago than this."` // default 24h
	DryRun    bool          `json:"dry_run,omitempty" help:"Report what would be done without doing it."`
}

// SessionReapResult names what was (or, with DryRun, would be) stopped and
// removed.
type SessionReapResult struct {
	Stopped []string `json:"stopped"`
	Removed []string `json:"removed"`
	DryRun  bool     `json:"dry_run,omitempty"`
}

// SessionCordonParams cordons one session (no new claims), with Drain
// also ends it once idle, or with Uncordon returns it to rotation.
type SessionCordonParams struct {
	ID       string `json:"id" arg:"" help:"Session id."`
	Drain    bool   `json:"drain,omitempty" kong:"-"`
	Uncordon bool   `json:"uncordon,omitempty" kong:"-"`
}

// SessionConfigParams sets ACP config options on one session (#304),
// applied between turns. Options keys are option ids; "effort" means
// reasoning_effort. Reset drops the override first, back to the pool's
// values.
type SessionConfigParams struct {
	ID      string            `json:"id"`
	Options map[string]string `json:"options,omitempty"`
	Reset   bool              `json:"reset,omitempty"`
}

// SessionCloseParams ends one session now (JOB-111). Its held tickets go
// back to their own pools, or to Handoff when set. DryRun only lists them,
// for a confirm.
type SessionCloseParams struct {
	ID      string `json:"id" arg:"" help:"Session id."`
	Handoff string `json:"handoff,omitempty" help:"Hand claimed and pre-assigned tickets to this pool instead of their own."`
	Reason  string `json:"reason,omitempty" short:"r" help:"Why, for the session and ticket comments."`
	DryRun  bool   `json:"dry_run,omitempty" help:"List the tickets the session holds without closing it."`
}

// SessionCloseResult names the tickets the session held and, unless
// DryRun, the closed session ticket.
type SessionCloseResult struct {
	ID      string         `json:"id"`
	DryRun  bool           `json:"dry_run,omitempty"`
	Held    []HeldTicket   `json:"held"`
	Session *domain.Ticket `json:"session,omitempty"`
}

// HeldTicket is a ticket a closing session held: claimed (in_progress) or
// pre-assigned (open). Pool is where it goes; empty when it has none and
// is only released.
type HeldTicket struct {
	ID     string        `json:"id"`
	Title  string        `json:"title"`
	Kind   domain.Kind   `json:"kind"`
	Status domain.Status `json:"status"`
	Pool   string        `json:"pool,omitempty"`
}

// SessionRenameParams sets a session's display name (#626). ID empty
// means the calling session. Name empty clears it back to the default.
type SessionRenameParams struct {
	ID   string `json:"id,omitempty" name:"id" help:"Session id. Default: the calling session."`
	Name string `json:"name" arg:"" help:"Display name. Not unique, never used for lookup."`
}

// SessionSendParams delivers text to a session as a message. Name the
// session by ID, or by Pool and Key; with Pool and Key and no open session
// for the key, a chat pool starts one. A busy session gets the message
// after its turn; Interrupt cancels the turn first.
type SessionSendParams struct {
	Attachments []AttachmentContent `json:"attachments,omitempty"`
	ID          string              `json:"id,omitempty"`
	Pool        string              `json:"pool,omitempty"`
	Key         string              `json:"key,omitempty"`
	Text        string              `json:"text"`
	Interrupt   bool                `json:"interrupt,omitempty"`
	// Context is background for the session's model, delivered with the
	// message in its own delimited block of the prompt. Clients that
	// show the conversation get it apart from the visible text
	// (SessionEvent.Context).
	Context string `json:"context,omitempty"`
	// Attach marks a send from `session attach --rw`; it is refused
	// unless the session's pool sets attach: rw.
	Attach bool `json:"attach,omitempty"`
	// NoReply records the message in a room without waking the agent.
	NoReply bool `json:"no_reply,omitempty"`
	// Reply forces waking the agent even in a reply_mode=mention room.
	Reply bool `json:"reply,omitempty"`
	// Gateway and Channel address a room via one of its gateway bindings.
	Gateway string `json:"gateway,omitempty"`
	Channel string `json:"channel,omitempty"`
	// Origin records the originating external gateway/channel for loop
	// prevention and cross-gateway attribution.
	Origin *domain.MessageOrigin `json:"origin,omitempty"`
}

// SessionSendResult names the session and the message ticket.
type SessionSendResult struct {
	Session string        `json:"session"`
	Message domain.Ticket `json:"message"`
	Started bool          `json:"started,omitempty"` // the send started the session
}

// SessionSubscribeParams streams a session's events after SinceSeq. The
// call stays open, sending NotifySessionEvent notifications, until the
// session closes or the client hangs up. Reconnect with the last seq seen.
// With SinceSeq 0, Tail > 0 starts at the last Tail journal frames.
type SessionSubscribeParams struct {
	ID       string `json:"id"`
	SinceSeq int64  `json:"since_seq,omitempty"`
	Tail     int64  `json:"tail,omitempty"`
	// Gateway and Channel identify a subscribing external gateway binding so
	// the controller enforces its direction, relay_humans, and echo suppression.
	Gateway string `json:"gateway,omitempty"`
	Channel string `json:"channel,omitempty"`
}

// SessionSubscribeResult is sent when the stream ends.
type SessionSubscribeResult struct {
	Seq        int64  `json:"seq"` // last journal seq sent
	Closed     bool   `json:"closed,omitempty"`
	Resolution string `json:"resolution,omitempty"`
}

// NotifySessionEvent is the notification session.subscribe sends.
const NotifySessionEvent = "session.event"

// Session event types.
const (
	EventTurnStart = "turn_start" // Text is the prompt
	EventText      = "text"       // Text is an agent message chunk
	EventImage     = "image"      // Images is set
	EventTool      = "tool"       // Tool is set
	EventTurnEnd   = "turn_end"   // StopReason, or Error
	EventState     = "state"      // Status and Resolution; Seq is 0
	// EventReasoning is an agent thought chunk; EventUsage carries Usage
	// (#535). EventNote carries a passive human-only room message before an
	// agent turn claims it (Seq is 0). Older clients ignore unknown types.
	EventReasoning = "reasoning"
	EventUsage     = "usage"
	EventNote      = "note"
)

// SessionEvent is one item of a session's output, read from its journal.
type SessionEvent struct {
	Session string `json:"session"`
	Seq     int64  `json:"seq,omitempty"`
	// First is the initial journal window's lower bound, including frames
	// that produce no visible output. State events do not advance Seq.
	First  int64          `json:"first,omitempty"`
	Time   *time.Time     `json:"time,omitempty"`
	Type   string         `json:"type"`
	Text   string         `json:"text,omitempty"`
	Images []SessionImage `json:"images,omitempty"`
	// Context is the part of a turn_start prompt that was addressed to
	// the model only (session.send context), kept out of Text.
	Context    string          `json:"context,omitempty"`
	Messages   []PromptMessage `json:"messages,omitempty"`
	RawPrompt  string          `json:"raw_prompt,omitempty"`
	Tool       *ToolSummary    `json:"tool,omitempty"`
	StopReason string          `json:"stop_reason,omitempty"`
	Error      string          `json:"error,omitempty"`
	Status     domain.Status   `json:"status,omitempty"`
	Resolution string          `json:"resolution,omitempty"`
	Usage      *Usage          `json:"usage,omitempty"`
}

// PromptMessage is original message content, before controller prompt assembly.
type PromptMessage struct {
	ID      string                `json:"id"`
	From    string                `json:"from"`
	Text    string                `json:"text"`
	Origin  *domain.MessageOrigin `json:"origin,omitempty"`
	Passive bool                  `json:"passive,omitempty"`
}

// PromptPresentation describes a prompt without changing its model input.
type PromptPresentation struct {
	Version  int             `json:"version"`
	Messages []PromptMessage `json:"messages,omitempty"`
	Context  string          `json:"context,omitempty"`
}

// MetaPresentation is controller-owned ACP metadata retained in the host journal.
const MetaPresentation = "jobshop/presentation"

// SessionImage is a validated native ACP raster image, with base64 data.
type SessionImage struct {
	MimeType string `json:"mime_type"`
	Data     string `json:"data"`
}

// ToolSummary is one tool call state change. Input and Output are the
// call's raw input and output when the frame has them, cut to
// MaxToolIO bytes, for clients that expand a tool row (#535).
type ToolSummary struct {
	ID     string `json:"id"`
	Title  string `json:"title,omitempty"`
	Status string `json:"status"`
	Input  string `json:"input,omitempty"`
	Output string `json:"output,omitempty"`
	// Target is what the call acts on (command, path, query), one line;
	// Intent is the input's intent field (jcode). Both persist across
	// the call's updates, like Title.
	Target string `json:"target,omitempty"`
	Intent string `json:"intent,omitempty"`
}

// AgentInfo is the agentInfo an ACP agent reports from initialize,
// so clients can switch display on the agent (jcode, claude-code, ...).
type AgentInfo struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}

// Usage is an ACP usage_update: tokens in context and the window size.
type Usage struct {
	Used int `json:"used"`
	Size int `json:"size"`
}

// MethodSessionJournal reads a session's ACP journal (#529).
var MethodSessionJournal = register("session.journal", SessionJournalParams{}, SessionJournalResult{})

// MethodSessionCancel cancels a session's running turn without sending
// anything (Desk's Stop, #535). Queued messages are delivered after it.
var MethodSessionCancel = register("session.cancel", IDParams{}, SessionCancelResult{})

// SessionCancelResult says whether a turn was running to cancel.
type SessionCancelResult struct {
	ID        string `json:"id"`
	Cancelled bool   `json:"cancelled"`
}

// SessionJournalParams pages a session's journal by seq. Kinds filters
// on msg.method or params.update.sessionUpdate; From on "agent" or
// "controller". Limit defaults to 500, at most 5000.
type SessionJournalParams struct {
	ID       string   `json:"id"`
	SinceSeq int64    `json:"since_seq,omitempty"`
	Limit    int      `json:"limit,omitempty"`
	Kinds    []string `json:"kinds,omitempty"`
	From     string   `json:"from,omitempty"`
}

// JournalFrame is one redacted journal frame.
type JournalFrame struct {
	Seq  int64           `json:"seq"`
	T    int64           `json:"t"`
	From string          `json:"from"`
	Msg  json.RawMessage `json:"msg"`
}

// SessionJournalResult is one page. NextSeq is the since_seq for the
// next call; Done means the page reached the end of the journal.
type SessionJournalResult struct {
	Frames  []JournalFrame `json:"frames"`
	NextSeq int64          `json:"next_seq"`
	Done    bool           `json:"done"`
}

// Journal search on VictoriaLogs (#530).
var (
	MethodJournalSearch   = register("journal.search", JournalSearchParams{}, JournalSearchResult{})
	MethodJournalBackfill = register("journal.backfill", JournalBackfillParams{}, JournalBackfillResult{})
)

// JournalSearchParams is a LogsQL query over shipped journal rows.
// Since is a lookback when Start is zero. Limit defaults to 1000, at
// most 10000.
type JournalSearchParams struct {
	Query string        `json:"query" arg:"" help:"LogsQL query. Rows are deduped by (session, seq) with '| uniq by (session, seq)' if a resend made doubles."`
	Since time.Duration `json:"since,omitempty" help:"Look back this far, e.g. 2h. Default: all."`
	Start time.Time     `json:"start,omitzero" kong:"-"`
	Until time.Time     `json:"until,omitzero" help:"End of the window (RFC3339)."`
	Limit int           `json:"limit,omitempty" help:"Most rows (default 1000, max 10000)."`
}

// JournalSearchResult holds VictoriaLogs result rows as it returned them:
// frame rows, or a stats pipe's columns. Truncated means Limit cut it.
type JournalSearchResult struct {
	Rows      []json.RawMessage `json:"rows"`
	Truncated bool              `json:"truncated,omitempty"`
}

// JournalBackfillParams ships existing journals from their cursors.
// Since limits it to sessions closed within it (open ones always).
type JournalBackfillParams struct {
	Since time.Duration `json:"since,omitempty" help:"Only sessions closed this recently, e.g. 168h (open sessions always). Default: all."`
}

// JournalBackfillResult counts what a backfill shipped.
type JournalBackfillResult struct {
	Sessions int `json:"sessions"`
	Frames   int `json:"frames"`
}

// Resolve normalizes the agent and repository to the pool's spelling.
// Otherwise a keyed session would claim nothing and use the default checkout.
func (p *SessionNewParams) Resolve(cfg *config.Config) error {
	if p.Pool != "" && p.Agent == "" {
		p.Agent = cfg.Pools[p.Pool].Agent
	}
	if p.Repo != "" {
		repo := cfg.Pools[p.Pool].RepoKey(p.Repo)
		if repo == "" {
			return fmt.Errorf("%w: pool %q has no repos entry %q", domain.ErrInvalid, p.Pool, p.Repo)
		}
		p.Repo = repo
	}
	return nil
}

// SessionSelection distinguishes a closed-session query from an all-session
// listing, which also checks for live hosts without an open ticket.
type SessionSelection struct {
	Statuses  []domain.Status
	EndedOnly bool
	state     string
	cutoff    time.Time
}

// Selection validates session filters and resolves relative times.
func (p SessionListParams) Selection(now time.Time) (SessionSelection, error) {
	if p.Since < 0 {
		return SessionSelection{}, fmt.Errorf("%w: since must not be negative", domain.ErrInvalid)
	}
	q := SessionSelection{state: p.State, EndedOnly: p.State != "" || p.Since > 0}
	switch {
	case q.EndedOnly:
		q.Statuses = []domain.Status{domain.StatusClosed}
	case p.All:
		q.Statuses = []domain.Status{""}
	default:
		q.Statuses = []domain.Status{domain.StatusOpen, domain.StatusInProgress}
	}
	if p.Since > 0 {
		q.cutoff = now.Add(-p.Since)
	}
	return q, nil
}

// Matches applies the resolved filters to a session ticket.
func (q SessionSelection) Matches(t domain.Ticket) bool {
	return (q.state == "" || q.state == t.Resolution) && (q.cutoff.IsZero() || !t.ClosedAt.Before(q.cutoff))
}

// LiveSessionInfo projects a session's ticket and held work. Control fills
// the process, journal and redacted tool details from the live host.
func LiveSessionInfo(id string, sess *domain.Ticket, held []domain.Ticket) SessionInfo {
	info := SessionInfo{ID: id}
	var sessTicket domain.Ticket
	if sess != nil {
		sessTicket = *sess
		info.Ticket = sess
		if f, err := domain.DecodeFields[domain.SessionFields](sessTicket); err == nil {
			info.DisplayName = f.DisplayName
			info.Suspended, info.Parked = f.Suspended, f.Parked
			if f.Cordoned != nil {
				info.Cordon = f.Cordoned.Reason
			}
			info.Model, info.Effort, info.Override = f.Model, f.Effort, f.Override
			if f.AgentName != "" {
				info.Agent = &AgentInfo{Name: f.AgentName, Version: f.AgentVersion}
			}
		}
	}
	if len(held) > 0 {
		info.Current = held[0].ID
	}
	if info.DisplayName == "" {
		info.DisplayName = defaultDisplayName(sessTicket, held)
	}
	return info
}

// defaultDisplayName labels a session with no name of its own (#626):
// its pool and the title of the ticket it works, else its ticket title.
func defaultDisplayName(sess domain.Ticket, held []domain.Ticket) string {
	if len(held) > 0 && held[0].Title != "" {
		if sess.Pool != "" {
			return sess.Pool + ": " + held[0].Title
		}
		return held[0].Title
	}
	return sess.Title
}

// ClosedSessionInfo is a closed session's list entry from its ticket
// alone: its host is stopped, so the saved Ended state is current.
func ClosedSessionInfo(t domain.Ticket) SessionInfo {
	info := SessionInfo{ID: t.ID, Ticket: &t}
	if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
		info.DisplayName = f.DisplayName
		info.Model, info.Effort, info.Override = f.Model, f.Effort, f.Override
		if e := f.Ended; e != nil {
			info.HostPid, info.Seq, info.SeqTime, info.Exit = e.HostPid, e.Seq, e.SeqTime, e.Exit
		}
	}
	if info.DisplayName == "" {
		info.DisplayName = defaultDisplayName(t, nil)
	}
	return info
}

// toolTargetKeys are rawInput keys that name what a tool call acts on,
// most specific first. ACP leaves rawInput to the agent; these are the
// names common agents use for a command, a file and a search.
var toolTargetKeys = []string{"command", "cmd", "file_path", "path", "filePath", "url", "query", "pattern"}

// MaxToolTarget bounds ToolTarget and ToolIntent, so a long command
// does not widen a list row.
const MaxToolTarget = 200

// ToolTarget is a one-line label for what a tool call acts on: a
// command, file path or query from its raw input, else the first of its
// locations. Empty when neither says.
func ToolTarget(rawInput json.RawMessage, locations []string) string {
	var in map[string]any
	if json.Unmarshal(rawInput, &in) == nil {
		for _, k := range toolTargetKeys {
			if s, ok := in[k].(string); ok && strings.TrimSpace(s) != "" {
				return oneLine(s)
			}
		}
	}
	if len(locations) > 0 {
		return oneLine(locations[0])
	}
	return ""
}

// ToolIntent is the raw input's intent field: jcode tools carry a short
// reason for every call there. Other agents leave it empty.
func ToolIntent(rawInput json.RawMessage) string {
	var in struct {
		Intent string `json:"intent"`
	}
	if json.Unmarshal(rawInput, &in) != nil {
		return ""
	}
	return oneLine(in.Intent)
}

func oneLine(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > MaxToolTarget {
		s = string(r[:MaxToolTarget]) + "…"
	}
	return s
}
