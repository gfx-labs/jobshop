// Package service runs conversation mutations inside the controller. It owns
// chat lifecycle, attention answers, reports, decisions and escalations. The
// controller supplies live operations, not its runners or provider clients.
package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Service is shared by all callers in one controller. Config and LeaseDur
// read live settings, while sweeps use their caller's config snapshot.
type Service struct {
	Store        store.Store
	Root         config.Root
	Log          *slog.Logger
	Config       func() *config.Config
	Now          func() time.Time
	LeaseDur     func() time.Duration
	Source       func(*config.Config) attention.Source
	RequireGrant func(rpc.Whoami, string, string) error
	RedactWrite  func(rpc.Whoami, string, string, ...*string)
	EditMeta     func(context.Context, string, string, func(domain.Ticket, map[string]json.RawMessage) (bool, error)) (domain.Ticket, error)
	SetPackMeta  func(context.Context, string, string, string, any) (domain.Ticket, error)
	CloseTicket  func(context.Context, *config.Config, rpc.Whoami, rpc.CloseParams) (any, error)

	Sessions Sessions
	Stream   Stream
	Workflow Workflow
	Issues   Issues
	Reports  Reports
	chatMu   sync.Mutex // serializes named chat planning and writes
}

// Sessions connects chat tickets to the live supervisor and its revision-checked writes.
type Sessions struct {
	Start          func(ctx context.Context, cfg *config.Config, actor, pool, key string) (domain.Ticket, error)
	Restore        func(domain.Ticket) error
	Close          func(context.Context, rpc.Whoami, rpc.SessionCloseParams) (any, error)
	Info           func(context.Context, string) (rpc.SessionInfo, error)
	Load           func(context.Context, string) (domain.Ticket, domain.SessionFields, error)
	UpdateFields   func(context.Context, string, func(*domain.SessionFields)) error
	SetDisplayName func(context.Context, string, string, string) error
	Notify         func(context.Context, string, store.NewTicket, domain.MessageFields) (domain.Ticket, error)
	Counted        func([]domain.Ticket) int
	Draining       func() bool
	Wake           func(string)
	Watch          func(string) func()
	Watched        func(string) bool
	IsReadOnly     func(string) bool
	SetReadOnly    func(string, bool)
}

// Stream supplies session event and Desk connections without exposing sockets.
type Stream struct {
	Watch    func() (<-chan rpc.Event, <-chan struct{}, func())
	Publish  func([]rpc.Event)
	Redactor func(string) *redact.Redactor
	Clock    func() clock.Clock
}

// Workflow contains the run, pool and wait operations used by attention actions and reviews.
type Workflow struct {
	LoadRun           func(context.Context, string) (domain.Ticket, domain.RunFields, error)
	SetRunState       func(context.Context, string, domain.Ticket, domain.RunFields, string, string) (domain.Ticket, error)
	SettleEscalations func(context.Context, string)
	RunResult         func(context.Context, domain.Ticket) (rpc.RunResult, error)
	RunResume         func(context.Context, rpc.Whoami, rpc.RunResumeParams) (any, error)
	RunCancel         func(context.Context, rpc.Whoami, rpc.RunCancelParams) (any, error)
	PoolUnquarantine  func(context.Context, rpc.Whoami, rpc.PoolParams) (any, error)
	ProbeNow          func(string, time.Time) error
	WaitAdd           func(context.Context, rpc.Whoami, rpc.WaitAddParams) (any, error)
	WaitClear         func(context.Context, rpc.Whoami, rpc.WaitClearParams) (any, error)
	WithWait          func(domain.Ticket, *domain.Wait) (json.RawMessage, error)
	FollowsLive       func(*config.Config, string) bool
	PromptCommentSize int
	Record            func(context.Context, string, domain.Ticket, string, string)
	EscalatePool      func(context.Context, *config.Config, *domain.Ticket, string)
	ReviewFinding     func(context.Context, domain.Ticket, string)
}

// Issues applies proposal changes with the controller's tracker credentials.
type Issues struct {
	RefNumber         func(any) int
	GitHubWrite       func(context.Context, string, attention.IssueChange) error
	IsNotFound        func(error) bool
	ApproveLinear     func(context.Context, string, string) error
	RejectLinear      func(context.Context, string, string) error
	LinearIntakeState func(string) string
	CountClose        func(context.Context, domain.Ticket)
	WakeWaits         func()
}

// Reports connects worker reports to claims, learning and waiting work.
type Reports struct {
	Current            func(context.Context, rpc.Whoami, string) (string, error)
	HeldClaim          func(context.Context, rpc.Whoami, string) (store.Claim, error)
	BlockedLabel       string
	RecordAnswer       func(context.Context, domain.Ticket, string, string, string)
	Unblock            func(context.Context, domain.Ticket)
	WakeQuestionClosed func(domain.Ticket)
}

func forbidden(format string, args ...any) error {
	return fmt.Errorf("%w: %s", rpc.ErrForbidden, fmt.Sprintf(format, args...))
}

func requireAdmin(sc rpc.Whoami, what string) error {
	if !sc.Admin {
		return forbidden("%s needs the admin socket", what)
	}
	return nil
}
