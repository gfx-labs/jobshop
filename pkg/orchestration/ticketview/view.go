// Package ticketview builds read-only ticket graphs, traces and timelines.
package ticketview

import (
	"context"
	"log/slog"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// View reads live state without owning the controller.
type View struct {
	Store   store.Store
	Config  func() *config.Config
	Now     func() time.Time
	Busy    func(string) bool
	Current func(context.Context, rpc.Whoami, string) (string, error)
	Log     *slog.Logger
}
