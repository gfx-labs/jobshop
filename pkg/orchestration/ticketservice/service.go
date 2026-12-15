// Package ticketservice owns ticket edits and inbox decisions inside the
// controller process. The controller authenticates callers and owns the store.
package ticketservice

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Store exposes individual ticket operations and the collections used by
// inbox leases and write keys. It does not grant graph or lifecycle access.
type Store interface {
	ingest.InboxStore
	Get(context.Context, string) (domain.Ticket, error)
	List(context.Context, store.Filter) ([]domain.Ticket, error)
	Update(context.Context, string, string, store.Update) (domain.Ticket, error)
	Create(context.Context, string, store.NewTicket) (domain.Ticket, error)
	AddComment(context.Context, string, string, string) (domain.Comment, error)
}

// Service is shared by the controller's RPCs, pollers and supervisor.
// Passes take their config snapshot explicitly. Independent calls use Config.
type Service struct {
	Store   Store
	Config  func() *config.Config
	Root    config.Root
	Clock   clock.Clock
	Started time.Time
	Log     *slog.Logger
	Metrics *telemetry.Metrics
	Queue   *queue.Service

	GitHubApp      func(config.Identity) *github.Client
	LinearClient   func(*config.Config, string) (*linear.Client, error)
	RunHooks       func(context.Context, *config.Config, hooks.GuardEvent) hooks.Answer
	EnqueueHooks   func(context.Context, []domain.InboxItem) error
	Events         func([]domain.InboxItem)
	Threads        func() *threads.Engine
	DeliverThread  func(context.Context, threads.Thread, []threads.Comment, []*threads.Follower, time.Time, time.Duration) error
	AdmitActivity  func(context.Context, []rpc.ActivityItem)
	RecordRedacted func(actor, what, target string)
	AskedHuman     func(context.Context, string) (rpc.GuardResult, bool)

	upsertMu     sync.Mutex
	orphanMu     sync.Mutex
	orphanWarned map[string]string
	reconcileAt  time.Time
}
