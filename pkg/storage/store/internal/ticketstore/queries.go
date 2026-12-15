package ticketstore

import "context"

// Queries binds the shared operations to one engine connection or transaction.
type Queries interface {
	BlockingPathExists(ctx context.Context, arg BlockingPathExistsParams) (bool, error)
	DeleteEdge(ctx context.Context, arg DeleteEdgeParams) (int64, error)
	DeleteLabel(ctx context.Context, arg DeleteLabelParams) (int64, error)
	InsertComment(ctx context.Context, arg InsertCommentParams) (Comment, error)
	InsertEdge(ctx context.Context, arg InsertEdgeParams) error
	InsertHistory(ctx context.Context, arg InsertHistoryParams) error
	InsertLabel(ctx context.Context, arg InsertLabelParams) (int64, error)
	LabelsFor(ctx context.Context, ids []string) ([]Label, error)
	ListEdges(ctx context.Context, id string) ([]Edge, error)
	CountChildren(ctx context.Context, parent string) (int64, error)
	BumpSeq(ctx context.Context, prefix string) (int64, error)
	StartSeq(ctx context.Context, prefix string, last int64) error
	TicketExists(ctx context.Context, id string) (bool, error)
	TicketIDsWithPrefix(ctx context.Context, p string) ([]string, error)
	AddTicketResource(ctx context.Context, arg AddTicketResourceParams) error
	ClearTicketResources(ctx context.Context, ticketID string) error
	DeleteResourceCaps(ctx context.Context) error
	DeleteResourceProviders(ctx context.Context) error
	DeleteSlot(ctx context.Context, arg DeleteSlotParams) error
	GetSlot(ctx context.Context, arg GetSlotParams) (ResourceSlot, error)
	InsertResourceCap(ctx context.Context, arg InsertResourceCapParams) error
	InsertResourceProvider(ctx context.Context, name string) error
	InsertSlot(ctx context.Context, arg InsertSlotParams) error
	ListSlots(ctx context.Context) ([]ResourceSlot, error)
	MarkSlotsReleasing(ctx context.Context, updatedAt int64) error
	ProviderDemand(ctx context.Context, pool string) (ProviderDemandRow, error)
	ProviderEmpty(ctx context.Context, id string) (int64, error)
	ResourceCaps(ctx context.Context) ([]ResourceCap, error)
	ResourceFull(ctx context.Context, id string) (int64, error)
	ResourceUse(ctx context.Context) ([]ResourceUseRow, error)
	ResourceWaiters(ctx context.Context, now int64) ([]ResourceWaitersRow, error)
	ResourceWaiting(ctx context.Context) ([]ResourceWaitingRow, error)
	TakeSlot(ctx context.Context, arg TakeSlotParams) (ResourceSlot, error)
	TicketProviderResources(ctx context.Context, id string) ([]string, error)
	UpdateSlot(ctx context.Context, arg UpdateSlotParams) error
	AddTicketMeta(ctx context.Context, arg AddTicketMetaParams) error
	ClaimWriteTicket(ctx context.Context, arg ClaimWriteTicketParams) (int64, error)
	ClearTicketMeta(ctx context.Context, ticketID string) error
	ExpireWriteTicket(ctx context.Context, arg ExpireWriteTicketParams) (int64, error)
	ExpiredLeases(ctx context.Context, now int64) ([]string, error)
	GetTicket(ctx context.Context, id string) (Ticket, error)
	Heartbeat(ctx context.Context, arg HeartbeatParams) (int64, error)
	HeldBy(ctx context.Context, holder string) ([]string, error)
	InsertTicket(ctx context.Context, arg InsertTicketParams) error
	SetParent(ctx context.Context, arg SetParentParams) error
	WriteTicket(ctx context.Context, arg WriteTicketParams) (int64, error)
}
