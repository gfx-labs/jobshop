// Package hooksvc runs guards and durable callbacks in the controller process.
// It shares the controller's run lock with explicit starts and run state changes.
package hooksvc

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/gfx-labs/acphost/pkg/cgroup"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Tickets limits hook mutations to journal records, approvals, comments and
// planned graphs. Run state changes use the controller's shared writers.
type Tickets interface {
	hooks.Collections
	Get(context.Context, string) (domain.Ticket, error)
	List(context.Context, store.Filter) ([]domain.Ticket, error)
	CommentsFor(context.Context, []string) (map[string][]domain.Comment, error)
	Comments(context.Context, string) ([]domain.Comment, error)
	OpenRun(context.Context, string, string) (domain.Ticket, error)
	ReadSetCurrent(context.Context, map[string]int64) bool
	Plan(context.Context, *hooks.Runtime, string, hooks.Invocation, map[int]hooks.PreparedRun) (store.Graph, error)
	CheckPlan(context.Context, *hooks.Runtime, hooks.Invocation, *domain.RunAutomation) error
	Apply(context.Context, string, store.Graph) ([]domain.Ticket, error)
	CreateApproval(context.Context, store.NewTicket) (domain.Ticket, error)
	Comment(context.Context, string, string, string)
}

// Start is a callback's resolved start_run action. Project bounds a non-admin caller.
type Start struct {
	Admin                         bool
	Project, Workflow, Key, Title string
	Inputs                        map[string]any
	Vars                          map[string]string
}

// Deps binds existing controller operations without exposing the controller or its store.
type Deps struct {
	Live          func() *hooks.Runtime
	Dir           string
	Log           *slog.Logger
	Now           func() time.Time
	After         func(time.Duration) <-chan time.Time
	Context       func() context.Context
	Go            func(func())
	Exe           func() (string, error)
	Cgroup        func(*config.Config, string) (*cgroup.Cgroup, error)
	GitHubForRepo func(*config.Config, string, string) (*github.Client, error)
	GitHubFor     func(string, config.Identity, string) *github.Client
	LinearFor     func(*config.Config, string) *linear.Client
	Eval          func(context.Context, *config.Config, string, config.Trigger) (triggers.State, error)
	HoldChat      func(context.Context, string)
	WakePass      func()

	RunMu            sync.Locker
	PrepareRun       func(context.Context, *config.Config, Start) (hooks.PreparedRun, error)
	WriteRunFields   func(context.Context, string, domain.Ticket, domain.RunFields, string) (domain.Ticket, error)
	SetRunState      func(context.Context, string, domain.Ticket, domain.RunFields, string, string) (domain.Ticket, error)
	RecordRunFinding func(context.Context, domain.Ticket, domain.RunFields)
	WakeRun          func(string)
	RemoveRunDir     func(string)
	RunChanged       func(context.Context, string)
}

// Service hosts the durable engine and its single bounded drain.
type Service struct {
	*hooks.Engine
	deps    Deps
	tickets Tickets
	worker  hooks.Worker
}

// New binds the engine without starting work until the controller calls Kick.
func New(t Tickets, d Deps) *Service {
	s := &Service{tickets: t, deps: d}
	s.Engine = hooks.New(t, s, d.Dir, d.Now, d.Log)
	s.worker = hooks.Worker{Go: d.Go, Context: d.Context, Enqueue: s.EnqueueRuns, Process: s.Process, Log: d.Log}
	return s
}

// CurrentHooks returns the programs and configuration from the same reload.
func (s *Service) CurrentHooks() *hooks.Runtime { return s.deps.Live() }

func (s *Service) loadRun(ctx context.Context, id string) (domain.Ticket, domain.RunFields, error) {
	return workflow.TicketSource(s.tickets.Get).LoadRun(ctx, id)
}
