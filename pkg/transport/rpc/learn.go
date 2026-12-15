package rpc

import (
	"time"
)

// LearnParams records a learning (#264). Kind is correction, failure or
// workaround; Scope is global, repo:<owner/name> or pool:<name> (default:
// the ticket's repo or pool, else global). Ticket defaults to the
// session's current ticket.
type LearnParams struct {
	Kind    string `json:"kind"`
	Summary string `json:"summary"`
	Fix     string `json:"fix,omitempty"`
	Scope   string `json:"scope,omitempty"`
	Ticket  string `json:"ticket,omitempty"`
}

// LearnListParams filters learn.list. The result is []store.Learning,
// newest first.
type LearnListParams struct {
	Since  time.Duration `json:"since,omitempty"`
	Scope  string        `json:"scope,omitempty"`
	Kind   string        `json:"kind,omitempty"`
	Status string        `json:"status,omitempty"`
	Ticket string        `json:"ticket,omitempty"`
	// DuplicateOf lists the duplicates of this learning id (JOB-199).
	DuplicateOf int64 `json:"duplicate_of,omitempty"`
	Limit       int   `json:"limit,omitempty"`
}

// LearnUpdateParams sets the status and PR of learnings (#273). The
// curator sets PR while they stay open; whoever sees the PR merge or
// close sets applied or rejected. Empty Status keeps each one's status,
// empty PR keeps its PR. The result is the updated []store.Learning.
type LearnUpdateParams struct {
	IDs    []int64 `json:"ids"`
	Status string  `json:"status,omitempty"`
	PR     string  `json:"pr,omitempty"`
	// DuplicateOf marks IDs as duplicates of this open learning (JOB-199).
	// It excludes Status and PR.
	DuplicateOf int64 `json:"duplicate_of,omitempty"`
	// MergedAt is when the PR merged; with status applied it starts the
	// curator gate's window (#274). Zero means now.
	MergedAt time.Time `json:"merged_at,omitzero"`
}

// LearnExpireParams sets expired on open learnings recorded more than
// OlderThan ago that have no PR (JOB-198). Scope and Kind filter as in
// learn.list. Admin only. The result is LearnExpireResult.
type LearnExpireParams struct {
	OlderThan time.Duration `json:"older_than"`
	Scope     string        `json:"scope,omitempty"`
	Kind      string        `json:"kind,omitempty"`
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
	ID   int64         `json:"id,omitempty"`
	Runs int           `json:"runs,omitempty"`
	Age  time.Duration `json:"age,omitempty"`
}

// LearnEditsParams filters learn.edits. The result is []store.MemoryEdit.
type LearnEditsParams struct {
	State string `json:"state,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

// MemoryWriteParams writes one file in the local memory directory (#592):
// Scope is global, repo/<owner>__<name>, pool/<name> or skills/<name>.
// The controller checks the cap, writes Text and records a memory edit
// holding the previous text, which the curator gate restores on
// not_helped. Learnings are the ids the write addresses. The result is
// the recorded store.MemoryEdit.
type MemoryWriteParams struct {
	Scope     string  `json:"scope"`
	Text      string  `json:"text"`
	Learnings []int64 `json:"learnings,omitempty"`
}

// MemoryShowParams lists the local memory files; Scope narrows to one.
type MemoryShowParams struct {
	Scope string `json:"scope,omitempty"`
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
