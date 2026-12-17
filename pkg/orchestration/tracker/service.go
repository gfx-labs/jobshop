// Package tracker connects the GitHub and Linear readers, feed, subscriptions
// and trigger engines for one controller. All use the same identity clients.
package tracker

import (
	"context"
	"log/slog"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/orchestration/outage"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Credentials keeps key files and the minter's token cache in the controller.
type Credentials interface {
	CanMint() bool
	Token(context.Context, string, config.Identity, string) (rpc.IdentityTokenResult, error)
	Renew(context.Context, string, config.Identity, string, string) (rpc.IdentityTokenResult, error)
	Login(context.Context, string, config.Identity) (string, error)
	Probe(context.Context, string, config.Identity, string) error
}

// Dependencies are shared runtime services and operations owned by other
// subsystems. Config and sources stay live across reloads.
type Dependencies struct {
	Root config.Root
	triggers.Host
	After       func(time.Duration) <-chan time.Time
	OffCalls    func() *offpass.Calls
	Queue       func() *queue.Service
	Credentials Credentials
	HostToken   apicall.Source
	JWT         func(config.Identity, time.Time) (string, error)
	IsOutage    func(error) bool
	Outages     *outage.Tracker
	OutageProbe time.Duration
	StepEvent   func(context.Context, *config.Config, domain.Ticket)

	ActivitySource func() activity.Source
	ThreadSource   func() threads.Source
	LinearURL      func() string
	InboxActivity  func(context.Context, []rpc.ActivityItem)
	InboxComment   threads.Put
	Ingest         func(context.Context)
	Changed        func(time.Time)
	CommentOnce    func(context.Context, string, string)
	Record         func(context.Context, string, domain.Ticket, string, string)
	NotifySession  func(context.Context, string, store.NewTicket, domain.MessageFields) (domain.Ticket, error)
	OpenSession    func(context.Context, string) (domain.Ticket, error)
	Answer         func(context.Context, rpc.AnswerParams) error
	SetPackMeta    func(context.Context, string, string, string, any) (domain.Ticket, error)
	RunTriggers    func(context.Context)
	StartRun       func(context.Context, *config.Config, rpc.RunStartParams, map[string]string) (domain.Ticket, bool, error)
	FindingTitle   func(context.Context, *config.Config, config.Trigger, triggers.Finding, string, string) (string, error)
	ExtraTrackers  []issuetracker.Tracker
}

// Service owns the lifetime of the readers and their caches. Constructing
// the engines does not start goroutines, read the store or load the feed.
type Service struct {
	d        Dependencies
	clients  apiClients
	trackers *issuetracker.Registry
	Activity *activity.Service
	Linear   *linearsvc.Service
	Threads  *threads.Engine
	Triggers *triggers.Engine
}

type engineHost struct{ s *Service }

func (h engineHost) Config() *config.Config { return h.s.d.Config() }
func (h engineHost) Now() time.Time         { return h.s.d.Now() }
func (h engineHost) Log() *slog.Logger      { return h.s.d.Log() }
func (h engineHost) Store() store.Store     { return h.s.d.Store() }

// New wires the engines together without starting any polling loops.
func New(d Dependencies) *Service {
	s := &Service{d: d}
	h := engineHost{s}
	s.Activity = activity.New(activityHost{h}, h.Log(), d.Root.Dir)
	s.Linear = linearsvc.New(linearHost{h})
	s.Threads = threads.New(threadsHost{h})
	s.Triggers = triggers.New(d.Host)
	s.trackers = issuetracker.NewRegistry(
		&linearTracker{s: s},
		&githubIssueTracker{s: s},
	)
	for _, t := range d.ExtraTrackers {
		s.trackers.Register(t)
	}
	return s
}

// Trackers returns the registry of configured external issue trackers.
func (s *Service) Trackers() *issuetracker.Registry { return s.trackers }

// RegisterTracker registers or replaces an external issue tracker adapter.
func (s *Service) RegisterTracker(t issuetracker.Tracker) { s.trackers.Register(t) }
