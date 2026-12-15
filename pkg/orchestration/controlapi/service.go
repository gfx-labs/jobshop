// Package controlapi implements the controller's ticket, session and Desk RPCs.
// Callers pass an authorized identity, never a socket or a runner.
package controlapi

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/orchestration/outage"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Service joins the current store and runtime state with the controller's
// long-lived host callbacks. Config and lease duration stay live across reloads.
type Service struct {
	*Host
	Pass
	Root   config.Root
	Build  rpc.VersionResult
	Cancel context.CancelFunc
}

// Pass contains only operations that use an explicit config snapshot. The
// supervisor can close a chat or publish a tick without a live config reader.
type Pass struct {
	*CloseHost
	Now     func() time.Time
	Store   store.Store
	Log     *slog.Logger
	Metrics *telemetry.Metrics
	Events  *eventstream.Hub
	Ticks   *tickprobe.History
	Outages *outage.Tracker
}

// Host supplies callbacks for live requests only.
type Host struct {
	Config  func() *config.Config
	StopAll func()
	TicketHost
	SessionHost
	DeskHost
}

// TicketHost connects writes to claim hooks, workflow reconciliation and chats.
type TicketHost struct {
	Orphaned       func(context.Context, *config.Config, string, int) ([]domain.Ticket, error)
	CheckAssign    func(context.Context, string, bool) error
	CheckInterrupt func(context.Context, string) error
	RedactWrite    func(rpc.Whoami, string, string, ...*string)
	NotePRRecorded func(context.Context, domain.Ticket, string)
	HoldChat       func(context.Context, string)

	LeaseDur       func() time.Duration
	ClaimHook      func(context.Context, rpc.Whoami, domain.Ticket) error
	ClaimDenyDefer time.Duration
	SessionCordon  func(context.Context, string) *domain.Cordon
	SessionRepo    func(context.Context, string) string
	ClaimNext      func(*config.Config, string, string, store.ClaimNext) store.ClaimNext
	RunChanged     func(context.Context, string)
	AssignDeferred func(context.Context, domain.Ticket, string)
	StepEvent      func(context.Context, *config.Config, domain.Ticket)
}

// CloseHost connects ticket closure to the supervisor and run engine.
type CloseHost struct {
	NoteExistingPRs func(context.Context, domain.Ticket, bool)

	CloseRequestChanges func(context.Context, *config.Config, rpc.Whoami, string, *store.Claim, string) (domain.Ticket, error)
	RebaseResolution    func(context.Context, domain.Ticket) (string, string)
	ReleaseForOutage    func(context.Context, *config.Config, string, store.Claim, string, string) (domain.Ticket, error)
	RecordStepFailure   func(context.Context, domain.Ticket, string, string)
	FailedReason        func(domain.Ticket) string
	ReconcileParents    func(context.Context, *config.Config, string)
	WakePass            func()
	StopRunner          func(string)
	EndSession          func(context.Context, *config.Config, string, string)
	EscalationClosed    func(context.Context, domain.Ticket)
	WakeQuestionClosed  func(domain.Ticket)
}

// SessionHost keeps session directories, host processes and runner locks
// under the supervisor's ownership.
type SessionHost struct {
	HumanSlot         func(context.Context, *config.Config, string) error
	NewSession        func(context.Context, *config.Config, string, string, rpc.SessionNewParams) (domain.Ticket, error)
	SocketPath        func(string) string
	SessionBusy       func(string) bool
	SessionInfoOf     func(string, *domain.Ticket, []domain.Ticket) rpc.SessionInfo
	OpenSessionTicket func(context.Context, string) (domain.Ticket, error)
	RestartRunner     func(string) (func(bool), error)
	CancelTurn        func(string) (bool, error)
	HostAlive         func(string) bool
	HostPID           func(string) int
	StopHost          func(string)
	ScannedOrphans    func(context.Context, []domain.Ticket) []string
	Orphans           func(context.Context, []domain.Ticket) []string
	RemoveWorktree    func(*config.Config, domain.Ticket, string)
	AttachmentDir     func(string) string
}

// DeskHost supplies the reads and command runners used by Desk and status.
type DeskHost struct {
	RunListData     func(context.Context, rpc.Whoami, rpc.RunListParams) ([]domain.Ticket, error)
	BatchListData   func(context.Context, rpc.Whoami, rpc.BatchListParams) ([]domain.Ticket, error)
	AttentionSource func() attention.Source
	RunDeskHandler  func(context.Context, *config.Config, string, config.DeskCommand, []byte) (rpc.DeskExecResult, int, error)
	RunDeskShell    func(context.Context, string, io.Reader, io.Writer, io.Writer) (exit int, signal string, err error)
}
