package rpc

import (
	"time"
)

// LearnParams records a learning (#264). Kind is correction, failure or
// workaround; Scope is global, repo:<owner/name> or pool:<name> (default:
// the ticket's repo or pool, else global). Ticket defaults to the
// session's current ticket.
type LearnParams struct {
	Kind    string `json:"kind" kong:"-"`
	Summary string `json:"summary" arg:"" help:"One line: what happened and what to do instead. Use - to read stdin."`
	Fix     string `json:"fix,omitempty" help:"The fix or the rule to follow next time."`
	Scope   string `json:"scope,omitempty" help:"global, repo:<owner/name> or pool:<name> (default: the ticket's repo or pool)."`
	Ticket  string `json:"ticket,omitempty" short:"t" help:"Ticket it is about (default: the session's current ticket)."`
}

// LearnListParams filters learn.list. The result is []store.Learning,
// newest first.
type LearnListParams struct {
	Since  time.Duration `json:"since,omitempty" help:"Only learnings newer than this, e.g. 24h."`
	Scope  string        `json:"scope,omitempty" help:"global, repo:<owner/name> or pool:<name>."`
	Kind   string        `json:"kind,omitempty" help:"Kind or glob, e.g. failure or review-*."`
	Status string        `json:"status,omitempty" enum:",open,applied,rejected,expired,duplicate" default:"" help:"open, applied, rejected, expired or duplicate."`
	Ticket string        `json:"ticket,omitempty" short:"t" help:"Only learnings about this ticket."`
	// DuplicateOf lists the duplicates of this learning id (JOB-199).
	DuplicateOf int64 `json:"duplicate_of,omitempty" name:"duplicate-of" help:"Only the duplicates of this learning id."`
	Limit       int   `json:"limit,omitempty" default:"50" help:"Most learnings to print."`
}

// LearnUpdateParams sets the status and PR of learnings (#273). The
// curator sets PR while they stay open; whoever sees the PR merge or
// close sets applied or rejected. Empty Status keeps each one's status,
// empty PR keeps its PR. The result is the updated []store.Learning.
type LearnUpdateParams struct {
	IDs    []int64 `json:"ids" arg:"" name:"id" help:"Learning ids."`
	Status string  `json:"status,omitempty" enum:",open,applied,rejected,expired" default:"" help:"open, applied, rejected or expired."`
	PR     string  `json:"pr,omitempty" name:"pr" help:"PR URL that addresses them."`
	// DuplicateOf marks IDs as duplicates of this open learning (JOB-199).
	// It excludes Status and PR.
	DuplicateOf int64 `json:"duplicate_of,omitempty" name:"duplicate-of" help:"Mark the ids as duplicates of this open learning, kept for the curator. Fails if it is not open or is one of the ids."`
	// MergedAt is when the PR merged; with status applied it starts the
	// curator gate's window (#274). Zero means now.
	MergedAt time.Time `json:"merged_at,omitzero" name:"merged-at" help:"With --status applied: when the PR merged (RFC3339, default now). Starts the curator gate's window."`
}

// LearnExpireParams sets expired on open learnings recorded more than
// OlderThan ago that have no PR (JOB-198). Scope and Kind filter as in
// learn.list. Admin only. The result is LearnExpireResult.
type LearnExpireParams struct {
	OlderThan time.Duration `json:"older_than" name:"older-than" required:"" help:"Expire open learnings recorded before now minus this, e.g. 120h."`
	Scope     string        `json:"scope,omitempty" help:"Only this scope: global, repo:<owner/name> or pool:<name>."`
	Kind      string        `json:"kind,omitempty" help:"Only this kind or glob, e.g. failure or review-*."`
}

// LearnExpireResult counts the learnings learn.expire changed.
type LearnExpireResult struct {
	Expired int `json:"expired"`
}

// LearnEvaluateParams runs the curator gate (#274) on pending memory
// edits that are due: Runs runs in their pools since the merge, or Age
// since it (defaults 20 and 72h). A nonzero ID evaluates that edit even
// when not due. The result is the evaluated []store.MemoryEdit.
type LearnEvaluateParams struct {
	ID   int64         `json:"id,omitempty" arg:"" optional:"" help:"Memory edit id: evaluate it even when not due."`
	Runs int           `json:"runs,omitempty" default:"20" help:"An edit is due after this many runs in its pools since the merge."`
	Age  time.Duration `json:"age,omitempty" default:"72h" help:"Or after this long since the merge."`
}

// LearnEditsParams filters learn.edits. The result is []store.MemoryEdit.
type LearnEditsParams struct {
	State string `json:"state,omitempty" enum:",pending,helped,not_helped" default:"" help:"pending, helped or not_helped."`
	Limit int    `json:"limit,omitempty" default:"50" help:"Most edits to print."`
}

// MemoryWriteParams writes one file in the local memory directory (#592):
// Scope is global, repo/<owner>__<name>, pool/<name> or skills/<name>.
// The controller checks the cap, writes Text and records a memory edit
// holding the previous text, which the curator gate restores on
// not_helped. Learnings are the ids the write addresses. The result is
// the recorded store.MemoryEdit.
type MemoryWriteParams struct {
	Scope     string  `json:"scope" arg:"" help:"global, repo/<owner>__<name>, pool/<name> or skills/<name>."`
	Text      string  `json:"text" kong:"-"`
	Learnings []int64 `json:"learnings,omitempty" help:"Learning ids the edit addresses (comma-separated)."`
}

// MemoryShowParams lists the local memory files; Scope narrows to one.
type MemoryShowParams struct {
	Scope string `json:"scope,omitempty" arg:"" optional:"" help:"Only this scope (global, repo/<owner>__<name>, pool/<name>, skills/<name>)."`
}

// MemoryShowResult is the memory directory and its files.
type MemoryShowResult struct {
	Dir   string       `json:"dir"`
	Files []MemoryFile `json:"files"`
}

// MemoryFile is one file of memory.show.
type MemoryFile struct {
	Path  string `json:"path"`
	Chars int    `json:"chars"`
	Text  string `json:"text"`
}
