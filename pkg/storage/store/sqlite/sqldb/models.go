package sqldb

import (
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
)

// Comment is a row of the comment table.
type Comment = ticketstore.Comment

// Edge is a row of the edge table.
type Edge = ticketstore.Edge

// FtsJournal is a row of the ftsjournal table.
type FtsJournal = ticketstore.FtsJournal

// FtsLearning is a row of the ftslearning table.
type FtsLearning = ticketstore.FtsLearning

// History is a row of the history table.
type History = ticketstore.History

// Label is a row of the label table.
type Label = ticketstore.Label

// Recall is a row of the recall table.
type Recall = ticketstore.Recall

// Record is a row of the record table.
type Record = ticketstore.Record

// ResourceCap is a row of the resourcecap table.
type ResourceCap = ticketstore.ResourceCap

// ResourceProvider is a row of the resourceprovider table.
type ResourceProvider = ticketstore.ResourceProvider

// ResourceSlot is a row of the resourceslot table.
type ResourceSlot = ticketstore.ResourceSlot

// Ticket is a row of the ticket table.
type Ticket = ticketstore.Ticket

// TicketMetum is a row of the ticketmetum table.
type TicketMetum = ticketstore.TicketMetum

// TicketResource is a row of the ticketresource table.
type TicketResource = ticketstore.TicketResource
