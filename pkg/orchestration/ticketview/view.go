// Package ticketview builds read-only ticket graphs, traces and timelines.
package ticketview

import (
	"context"
	"log/slog"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Reader limits the view to ticket and history reads.
type Reader interface {
	Get(context.Context, string) (domain.Ticket, error)
	List(context.Context, store.Filter) ([]domain.Ticket, error)
	Thread(context.Context, string, store.Parts) (store.Thread, error)
	HeldAt(context.Context, string, time.Time) ([]string, error)
}

// View reads live state without owning the controller.
type View struct {
	Store  Reader
	Config func() *config.Config
	Now    func() time.Time
	Busy   func(string) bool
	Log    *slog.Logger
}

// Scope carries caller visibility and resolves the current claim.
type Scope struct {
	Admin   bool
	Project string
	Current func(context.Context, string) (string, error)
}
