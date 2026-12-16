// Package poolservice runs pool and resource operations in the controller
// process. Callers authorize commands and supply the current pass's config.
package poolservice

import (
	"context"
	"log/slog"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/offpass"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Sessions bridges the supervisor. Runner handles never leave it.
type Sessions struct {
	BackingOff    func() map[string]bool
	HostCounted   func(context.Context, *config.Config) int
	SlotCapacity  func(context.Context, *config.Config, string) int
	ResumeReady   func(context.Context, string, config.Pool, int, int, []scaleplan.Parked) int
	Start         func(ctx context.Context, cfg *config.Config, pool, repo string) error
	OpenTicket    func(context.Context, string) (domain.Ticket, error)
	Cordon        func(context.Context, string) *domain.Cordon
	SetCordon     func(context.Context, string, string, *domain.Cordon) error
	Info          func(context.Context, string) (rpc.SessionInfo, error)
	RunnerPool    func(id string) (string, bool)
	Scope         func(id string) string
	ExitReason    func(id string) (string, bool)
	SandboxInputs func(domain.Ticket, domain.SessionFields) (spec host.Spec, exe, home string, err error)
}

// Outages is the pool-facing view of credential failures.
type Outages interface {
	Paused(pool string) bool
	Clear(pool string)
	Status() map[string]rpc.PoolOutage
}

// Deps shares the controller's per-root scheduler and isolation state with
// runners and reload. Config is for operations outside a supervisor pass.
type Deps struct {
	Root           config.Root
	Config         func() *config.Config
	Context        func() context.Context
	Go             func(func())
	Now            func() time.Time
	Log            *slog.Logger
	Metrics        *telemetry.Metrics
	Publish        func([]rpc.Event)
	Store          store.Store
	Scheduler      *scaleplan.Scheduler
	Outages        Outages
	Sessions       Sessions
	Cgroups        *sandbox.Cgroups
	DNSChecks      *sandbox.DNSChecks
	Preflight      func(host.Spec, ...host.PreflightOption) (host.PreflightReport, error)
	Calls          func() *offpass.Calls
	StepEvent      func(context.Context, *config.Config, domain.Ticket)
	EscalationChat func(context.Context, *config.Config, domain.Ticket)
}

// Service reconciles sessions, resource slots and step placement for one root.
type Service struct {
	d     Deps
	slots *slotprovider.Client
}

// New retains one provider client across passes for demand and health timing.
func New(d Deps) *Service {
	if d.Preflight == nil {
		d.Preflight = host.Preflight
	}
	return &Service{d: d, slots: slotprovider.New(slotHost{d}, d.Log)}
}

type slotHost struct{ d Deps }

func (h slotHost) Now() time.Time           { return h.d.Now() }
func (h slotHost) Go(f func())              { h.d.Go(f) }
func (h slotHost) Context() context.Context { return h.d.Context() }
func (h slotHost) Dir() string              { return h.d.Root.Dir }
func (h slotHost) Env() []string            { return session.InheritedEnv() }

func (h slotHost) Resources(ctx context.Context, pool string) (domain.ResourceReport, error) {
	return h.d.Store.Resources(ctx, pool)
}
