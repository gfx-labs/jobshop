// Package runservice applies workflow decisions in the controller process.
// The controller supplies its ticket operations, shared locks and callbacks
// into other services. No store, worker or process is started here.
package runservice

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Tickets is the ticket and claim surface for run transitions. Apply keeps
// batch adoption, cross-run edges and new tickets in a single transaction.
type Tickets interface {
	Get(context.Context, string) (domain.Ticket, error)
	List(context.Context, store.Filter) ([]domain.Ticket, error)
	Children(context.Context, string) ([]domain.Ticket, error)
	OpenRun(context.Context, string, string) (domain.Ticket, error)
	OpenBatch(context.Context, string, string) (domain.Ticket, error)
	Edges(context.Context, string) ([]domain.Edge, error)
	Comments(context.Context, string) ([]domain.Comment, error)
	NewID(string) (string, error)
	Apply(context.Context, string, store.Graph) ([]domain.Ticket, error)
	Update(context.Context, string, string, store.Update) (domain.Ticket, error)
	AddComment(context.Context, string, string, string) (domain.Comment, error)
	Claim(context.Context, string, string, time.Duration) (domain.Ticket, store.Claim, error)
	Heartbeat(context.Context, store.Claim, time.Duration) (store.Claim, error)
	Release(context.Context, string, string, *store.Claim, store.Outcome) (domain.Ticket, error)
}

// Scope identifies the actor and the project it can access.
type Scope struct {
	Admin                   bool
	Actor, Session, Project string
}

// Caller binds session operations to the same scope as the command.
type Caller struct {
	Scope
	DefaultProject func() (string, error)
	Current        func(context.Context, string) (string, error)
	HeldClaim      func(context.Context, string) (store.Claim, error)
	RedactComment  func(string, *string)
	ReviewFinding  func(context.Context, domain.Ticket)
}

func forbidden(format string, args ...any) error {
	return fmt.Errorf("%w: %s", rpc.ErrForbidden, fmt.Sprintf(format, args...))
}

const needsHumanLabel = triggers.NeedsHumanLabel

// Service shares RunMu with hook commits and escalation writers. During a
// pass, configuration always comes from the caller's snapshot.
type Service struct {
	Store            Tickets
	RunMu, CommentMu *sync.Mutex
	Log              *slog.Logger
	Clock            clock.Clock
	Wakes            *workflow.Wakes
	Commit           string

	Placement     workflow.Placement
	Intake        func(context.Context, *config.Config, workflow.RunPlan) error
	LinearClient  func(*config.Config, string) (*linear.Client, error)
	GitHubForRepo func(*config.Config, string, string) (*github.Client, error)
	PollerContext func(context.Context) context.Context
	RunWaits      func(context.Context, []domain.Ticket) ([]domain.ResourceWait, error)

	KickHooks           func()
	RecordRunFinding    func(context.Context, domain.Ticket, domain.RunFields)
	EscalateFailedSteps func(context.Context, *config.Config, []domain.Ticket)
	EscalateRun         func(context.Context, *config.Config, string) bool
	EscalationClosed    func(context.Context, domain.Ticket)
	Unblock             func(context.Context, domain.Ticket)
	RemoveRunDir        func(string)
	SweepRunDirs        func()
	RecordRunGauges     func(context.Context, *config.Config)
}

func (c *Service) closeTicket(ctx context.Context, actor, id string, claim *store.Claim, resolution string) (domain.Ticket, error) {
	return c.Store.Release(ctx, actor, id, claim, store.Outcome{Close: resolution})
}

// Live adds callbacks for RPCs and the wait pump. Passes do not have access
// to them, since they can observe a config reload mid-pass.
type Live struct {
	*Service
	Config           func() *config.Config
	RunLinks         func(context.Context, domain.Ticket, []domain.Ticket) ([]string, string, error)
	FollowLiveLocked func(context.Context, domain.Ticket, domain.RunFields) (domain.Ticket, domain.RunFields, error)
	RepinRun         func(context.Context, string, domain.Ticket, domain.RunFields) (domain.Ticket, domain.RunFields, error)
	ResumeHook       func(context.Context, string, domain.Ticket, domain.RunFields) (bool, error)
	EscalatePool     func(context.Context, *config.Config, *domain.Ticket, string)
	HoldChat         func(context.Context, string)
}
