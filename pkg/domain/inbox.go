package domain

import (
	"encoding/json"
	"time"
)

// Inbox states (#321). pending is a stored, not yet admitted item;
// dispatched and denied are terminal and pruned after retention.
const (
	InboxPending    = "pending"
	InboxAdmitted   = "admitted"
	InboxDenied     = "denied"
	InboxHeld       = "held"
	InboxDispatched = "dispatched"
)

// InboxStates lists every inbox state.
var InboxStates = []string{InboxPending, InboxAdmitted, InboxDenied, InboxHeld, InboxDispatched}

// InboxItem is one ingested webhook delivery or poller find (#318).
type InboxItem struct {
	ID         int64  `json:"id"`
	Source     string `json:"source"` // github or linear
	DeliveryID string `json:"delivery_id"`
	// Endpoint is the ingest endpoint the delivery came in on (#339);
	// empty for poller finds.
	Endpoint string `json:"endpoint,omitempty"`
	// NaturalKey names the event itself, independent of how it arrived
	// (#335), e.g. github:comment:a/b:123:<updated_at>. A webhook and a
	// poll of the same comment share it and dedupe to one item.
	NaturalKey string          `json:"natural_key,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	RepoOrTeam string          `json:"repo_or_team,omitempty"`
	Number     int64           `json:"number,omitempty"`
	CommentID  string          `json:"comment_id,omitempty"`
	Actor      string          `json:"actor,omitempty"`
	ReceivedAt time.Time       `json:"received_at"`
	Payload    json.RawMessage `json:"payload"`
	// Admitted is the payload after admission hooks; nil until admitted.
	Admitted    json.RawMessage `json:"admitted,omitempty"`
	State       string          `json:"state"`
	HookResults json.RawMessage `json:"hook_results"`
	Holder      string          `json:"holder,omitempty"`
	LeaseUntil  time.Time       `json:"lease_until,omitzero"`
	Attempts    int64           `json:"attempts"`
	UpdatedAt   time.Time       `json:"updated_at"`
}
