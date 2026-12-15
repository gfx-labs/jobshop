package control

import (
	"context"
	"io"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/controlapi"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) api() *controlapi.Service {
	return &controlapi.Service{
		Host: c.services.apiHost.get(c.apiHost),
		Pass: c.passAPI(), Root: c.root, Cancel: c.cancel,
		Build: rpc.VersionResult{Version: c.opt.Version, Commit: c.opt.Commit},
	}
}

func (c *Controller) passAPI() controlapi.Pass {
	return controlapi.Pass{
		CloseHost: c.services.apiClose.get(c.apiCloseHost), Now: c.now,
		Store: c.store, Log: c.log, Metrics: c.metrics, Events: c.events,
		Ticks: &c.ticks, Outages: &c.outages,
	}
}

func (c *Controller) apiCloseHost() *controlapi.CloseHost {
	return &controlapi.CloseHost{
		NoteExistingPRs: c.noteExistingPRs,
		CloseRequestChanges: func(ctx context.Context, cfg *config.Config, w rpc.Whoami, id string, cl *store.Claim, findings string) (domain.Ticket, error) {
			return c.closeRequestChanges(ctx, cfg, apiScope(w), id, cl, findings)
		},
		RebaseResolution: c.rebaseResolution, ReleaseForOutage: c.releaseForOutage,
		RecordStepFailure: c.recordStepFailure, FailedReason: failedReason,
		ReconcileParents: c.reconcileParents, WakePass: c.wakePass,
		StopRunner: c.stopRunner, EndSession: c.endSession,
		EscalationClosed: c.escalationClosed, WakeQuestionClosed: c.wakeQuestionClosed,
	}
}

func apiScope(w rpc.Whoami) scope {
	return scope{admin: w.Admin, actor: w.Actor, session: w.Session, project: w.Project, pool: w.Pool}
}

func (c *Controller) apiHost() *controlapi.Host {
	return &controlapi.Host{
		Config: c.config, StopAll: c.stopAll,
		TicketHost: controlapi.TicketHost{
			Orphaned: c.orphaned, CheckAssign: c.checkAssign, CheckInterrupt: c.checkInterrupt,
			RedactWrite: func(w rpc.Whoami, what, id string, texts ...*string) {
				c.redactWrite(apiScope(w), what, id, texts...)
			},
			NotePRRecorded: c.notePRRecorded, HoldChat: c.holdChat,
			LeaseDur: c.leaseDur, ClaimDenyDefer: claimDenyDefer,
			ClaimHook: func(ctx context.Context, w rpc.Whoami, t domain.Ticket) error {
				return c.claimHook(ctx, apiScope(w), t)
			},
			SessionCordon: c.sessionCordon, SessionRepo: c.sessionRepo, ClaimNext: c.claimNext,
			RunChanged: c.runChanged, AssignDeferred: c.assignDeferred, StepEvent: c.stepEvent,
		},
		SessionHost: controlapi.SessionHost{
			HumanSlot: c.humanSlot, SocketPath: c.socketPath, SessionBusy: c.sessionBusy,
			NewSession: func(ctx context.Context, cfg *config.Config, actor, project string, p rpc.SessionNewParams) (domain.Ticket, error) {
				return c.newSession(ctx, cfg, actor, project, p.Pool, p.Agent, p.Key, p.Title, p.DisplayName, p.Repo)
			},
			SessionInfoOf: c.sessionInfoOf, OpenSessionTicket: c.openSessionTicket,
			RestartRunner: c.super.RestartRequest, CancelTurn: c.super.Cancel,
			HostAlive: session.HostAlive, HostPID: session.HostPid, StopHost: c.stopHost,
			ScannedOrphans: func(ctx context.Context, open []domain.Ticket) []string {
				return c.sessionScanner().ScannedOrphans(ctx, open)
			},
			Orphans:        func(ctx context.Context, open []domain.Ticket) []string { return c.sessionScanner().Orphans(ctx, open) },
			RemoveWorktree: c.removeWorktree, AttachmentDir: c.attachmentDir,
		},
		DeskHost: controlapi.DeskHost{
			RunListData: func(ctx context.Context, w rpc.Whoami, p rpc.RunListParams) ([]domain.Ticket, error) {
				return c.runListData(ctx, apiScope(w), p)
			},
			BatchListData: func(ctx context.Context, w rpc.Whoami, p rpc.BatchListParams) ([]domain.Ticket, error) {
				return c.batchListData(ctx, apiScope(w), p)
			},
			AttentionSource: func() attention.Source { return attentionSource{c, c.config()} },
			RunDeskHandler:  c.runDeskHandler,
			RunDeskShell: func(ctx context.Context, command string, in io.Reader, out, stderr io.Writer) (int, string, error) {
				ex, err := c.hooks().RunIsolated(ctx, hooksvc.Command{Argv: hooksvc.ShArgv(command), Dir: c.root.Dir, Stdin: in, Stdout: out, Stderr: stderr, Name: "desk-exec"})
				return ex.ExitCode, ex.Signal, err
			},
		},
	}
}
