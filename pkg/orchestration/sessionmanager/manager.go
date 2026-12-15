// Package sessionmanager runs session drivers inside the controller process.
// It owns session ticket mutations, host lifetimes and turn delivery. The
// controller supplies authorization, CLI sockets and pool/workflow policy.
package sessionmanager

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Options contains only the process and turn settings consumed by drivers.
type Options struct {
	HostExe string
	Hosts   interface {
		Start(dir string) error
		Stop(dir string) bool
	}
	ShellProbe                               []string
	Poll, MessagePoll, Backoff, RestartDelay time.Duration
}

// Manager binds one controller's services to its persistent Supervisor.
// Config and lease duration stay live across reloads. Go joins each driver
// to the controller's shutdown wait group.
type Manager struct {
	Super    *Supervisor
	Store    Tickets
	Root     config.Root
	Context  context.Context
	Go       func(func())
	Config   func() *config.Config
	LeaseDur func() time.Duration
	Options  Options
	Clock    clock.Clock
	Log      *slog.Logger
	Tracer   trace.Tracer
	Metrics  *telemetry.Metrics

	// Process resources shared with command steps and the CLI listeners.
	GitMu          *sync.Mutex
	Cgroups        *sandbox.Cgroups
	DNS            *sandbox.DNSChecks
	IsolationKey   func(pool string) []string
	ApplyIsolation func(*host.Spec, string) error
	RunRuleCommand func(context.Context, string, string, io.Reader, io.Writer, io.Writer) error
	HostAlive      func(string) bool
	SocketPath     func(string) string
	OpenSession    func(domain.Ticket) error
	CloseSession   func(string)

	// Runners observe scheduling and outage decisions, never change them.
	Scheduler interface {
		ReadyChan(string) <-chan struct{}
		Drained(string) bool
		View(string) scaleplan.View
	}
	Outages interface {
		Paused(string) bool
		Hold(domain.Ticket) (string, bool)
	}
	KeepWarm       func(context.Context, string) bool
	SlotEnv        func(context.Context, domain.Ticket) []string
	QuarantinePool func(context.Context, string, string)
	PoolCrashed    func(string, string)
	CrashRelease   func(context.Context, string)

	// Notify the owning controller services after ticket and turn changes.
	CountClose             func(context.Context, domain.Ticket)
	StepEvent              func(context.Context, *config.Config, domain.Ticket)
	StepEvents             func(context.Context, *config.Config, []string)
	ScaleEvent             func(context.Context, string, string, string, int)
	Publish                func([]rpc.Event)
	RecordCgroupMetrics    func(context.Context, *config.Config, map[string][]string)
	RecordInboxGauges      func(context.Context, *config.Config)
	AnswerDelivered        func(context.Context, []domain.Ticket)
	RecordAttentionSummary func(context.Context, string, string)
}
