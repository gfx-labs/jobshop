package ticketstore

import (
	"database/sql"
)

// Comment is a row of the comment table.
type Comment struct {
	ID        int64
	TicketID  string
	Author    string
	Body      string
	CreatedAt int64
	EditedAt  int64
	Deleted   int64
}

// Edge is a row of the edge table.
type Edge struct {
	FromID    string
	ToID      string
	Kind      string
	CreatedAt int64
}

// FtsJournal is a row of the ftsjournal table.
type FtsJournal struct {
	Key  string
	Body string
}

// FtsLearning is a row of the ftslearning table.
type FtsLearning struct {
	Key  string
	Body string
}

// History is a row of the history table.
type History struct {
	Seq      int64
	TicketID string
	At       int64
	Actor    string
	Op       string
	Revision int64
	Diff     string
}

// Label is a row of the label table.
type Label struct {
	TicketID string
	Label    string
}

// Recall is a row of the recall table.
type Recall struct {
	Body     string
	Kind     string
	Ref      string
	TicketID string
	Project  string
	At       string
}

// Record is a row of the record table.
type Record struct {
	Collection string
	Key        string
	State      string
	Value      string
	Revision   int64
	Holder     string
	LeaseUntil int64
	Attempts   int64
	CreatedAt  int64
	UpdatedAt  int64
}

// ResourceCap is a row of the resourcecap table.
type ResourceCap struct {
	Name     string
	Capacity int64
}

// ResourceProvider is a row of the resourceprovider table.
type ResourceProvider struct {
	Name string
}

// ResourceSlot is a row of the resourceslot table.
type ResourceSlot struct {
	Pool      string
	ID        string
	State     string
	Env       string
	Ticket    string
	Fence     int64
	Removing  int64
	UpdatedAt int64
}

// Ticket is a row of the ticket table.
type Ticket struct {
	ID         string
	Project    string
	Kind       string
	Title      string
	Body       string
	Status     string
	Resolution string
	Priority   int64
	Pool       string
	Holder     string
	LeaseUntil int64
	Fence      int64
	ParentID   sql.NullString
	DeferUntil int64
	Ephemeral  int64
	Fields     string
	Meta       string
	Revision   int64
	CreatedBy  string
	CreatedAt  int64
	UpdatedAt  int64
	ClosedAt   int64
	FKey       sql.NullString
	FTo        sql.NullString
	FState     sql.NullString
	FWorkflow  sql.NullString
	FIndex     sql.NullInt64
	FWaiting   int64
}

// TicketMetum is a row of the ticketmetum table.
type TicketMetum struct {
	TicketID string
	Pack     string
	Mkey     string
	Value    string
}

// TicketResource is a row of the ticketresource table.
type TicketResource struct {
	TicketID string
	Rkey     string
	Rname    string
}

// BlockingPathExistsParams are the arguments of BlockingPathExists.
type BlockingPathExistsParams struct {
	Target string
	Start  string
}

// DeleteEdgeParams are the arguments of DeleteEdge.
type DeleteEdgeParams struct {
	FromID string
	ToID   string
	Kind   string
}

// DeleteLabelParams are the arguments of DeleteLabel.
type DeleteLabelParams struct {
	TicketID string
	Label    string
}

// InsertCommentParams are the arguments of InsertComment.
type InsertCommentParams struct {
	TicketID  string
	Author    string
	Body      string
	CreatedAt int64
}

// InsertEdgeParams are the arguments of InsertEdge.
type InsertEdgeParams struct {
	FromID    string
	ToID      string
	Kind      string
	CreatedAt int64
}

// InsertHistoryParams are the arguments of InsertHistory.
type InsertHistoryParams struct {
	TicketID string
	At       int64
	Actor    string
	Op       string
	Revision int64
	Diff     string
}

// InsertLabelParams are the arguments of InsertLabel.
type InsertLabelParams struct {
	TicketID string
	Label    string
}

// AddTicketResourceParams are the arguments of AddTicketResource.
type AddTicketResourceParams struct {
	TicketID string
	Rkey     string
	Rname    string
}

// DeleteSlotParams are the arguments of DeleteSlot.
type DeleteSlotParams struct {
	Pool string
	ID   string
}

// GetSlotParams are the arguments of GetSlot.
type GetSlotParams struct {
	Pool string
	ID   string
}

// InsertResourceCapParams are the arguments of InsertResourceCap.
type InsertResourceCapParams struct {
	Name     string
	Capacity int64
}

// InsertSlotParams are the arguments of InsertSlot.
type InsertSlotParams struct {
	Pool      string
	ID        string
	Env       string
	UpdatedAt int64
}

// ProviderDemandRow is one row of ProviderDemand.
type ProviderDemandRow struct {
	Waiting int64
	Oldest  int64
}

// ResourceUseRow is one row of ResourceUse.
type ResourceUseRow struct {
	Rkey string
	Held int64
}

// ResourceWaitersRow is one row of ResourceWaiters.
type ResourceWaitersRow struct {
	ID   string
	Rkey string
}

// ResourceWaitingRow is one row of ResourceWaiting.
type ResourceWaitingRow struct {
	Rkey    string
	Waiting int64
}

// TakeSlotParams are the arguments of TakeSlot.
type TakeSlotParams struct {
	Ticket    string
	Fence     int64
	UpdatedAt int64
	Pool      string
}

// UpdateSlotParams are the arguments of UpdateSlot.
type UpdateSlotParams struct {
	State     string
	Env       string
	Ticket    string
	Fence     int64
	Removing  int64
	UpdatedAt int64
	Pool      string
	ID        string
}

// AddTicketMetaParams are the arguments of AddTicketMeta.
type AddTicketMetaParams struct {
	TicketID string
	Pack     string
	Mkey     string
	Value    string
}

// ClaimWriteTicketParams are the arguments of ClaimWriteTicket.
type ClaimWriteTicketParams struct {
	Status           string
	Holder           string
	LeaseUntil       int64
	Fence            int64
	Revision         int64
	UpdatedAt        int64
	ID               string
	ExpectedRevision int64
}

// ExpireWriteTicketParams are the arguments of ExpireWriteTicket.
type ExpireWriteTicketParams struct {
	Status           string
	Resolution       string
	Holder           string
	LeaseUntil       int64
	Fields           string
	Revision         int64
	UpdatedAt        int64
	ClosedAt         int64
	ID               string
	ExpectedRevision int64
	Now              int64
}

// HeartbeatParams are the arguments of Heartbeat.
type HeartbeatParams struct {
	LeaseUntil int64
	Now        int64
	ID         string
	Holder     string
	Fence      int64
}

// InsertTicketParams are the arguments of InsertTicket.
type InsertTicketParams struct {
	ID         string
	Project    string
	Kind       string
	Title      string
	Body       string
	Status     string
	Resolution string
	Priority   int64
	Pool       string
	Holder     string
	LeaseUntil int64
	Fence      int64
	ParentID   sql.NullString
	DeferUntil int64
	Ephemeral  int64
	Fields     string
	Meta       string
	Revision   int64
	CreatedBy  string
	CreatedAt  int64
	UpdatedAt  int64
	ClosedAt   int64
	FKey       sql.NullString
	FTo        sql.NullString
	FState     sql.NullString
	FWorkflow  sql.NullString
	FIndex     sql.NullInt64
	FWaiting   int64
}

// SetParentParams are the arguments of SetParent.
type SetParentParams struct {
	ParentID sql.NullString
	ID       string
}

// WriteTicketParams are the arguments of WriteTicket.
type WriteTicketParams struct {
	Title            string
	Body             string
	Status           string
	Resolution       string
	Priority         int64
	Pool             string
	Holder           string
	LeaseUntil       int64
	Fence            int64
	DeferUntil       int64
	Fields           string
	FKey             sql.NullString
	FTo              sql.NullString
	FState           sql.NullString
	FWorkflow        sql.NullString
	FIndex           sql.NullInt64
	FWaiting         int64
	Meta             string
	Revision         int64
	UpdatedAt        int64
	ClosedAt         int64
	ID               string
	ExpectedRevision int64
}
