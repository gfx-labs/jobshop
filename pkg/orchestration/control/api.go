package control

import (
	"cmp"
	"context"
	"fmt"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/controlapi"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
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
			AttentionSource: func() attention.Source { return attentionSource{c, c.config()} },
		},
	}
}

// clk is the controller's clock; the wall clock for a Controller built
// without Run (internal tests).
func (c *Controller) clk() clock.Clock {
	if c.opt.Clock != nil {
		return c.opt.Clock
	}
	return clock.Real{}
}

func (c *Controller) now() time.Time { return c.clk().Now() }

// after is time.After on the controller's clock.
func (c *Controller) after(d time.Duration) <-chan time.Time { return c.clk().After(d) }

// endSession stops a session's socket, frees everything it held and removes
// its worktree.
func (c *Controller) endSession(ctx context.Context, cfg *config.Config, id, reason string) {
	c.sessions().EndSession(ctx, cfg, id, reason)
}

// sessionInfoOf is sessionInfo given the session's ticket (nil if it has
// none) and the in-progress tickets it holds.
func (c *Controller) sessionInfoOf(id string, sess *domain.Ticket, held []domain.Ticket) rpc.SessionInfo {
	dir := c.root.SessionDir(id)
	info := rpc.LiveSessionInfo(id, sess, held)
	info.Alive, info.HostPid = session.HostAlive(dir), session.HostPid(dir)
	c.super.FillInfo(id, &info)
	if info.ToolTarget != "" || info.ToolIntent != "" {
		// A command line can carry a secret: redact as the journal is.
		red := c.redactor(sessionEnv(dir))
		info.ToolTarget, info.ToolIntent = red.Text(info.ToolTarget), red.Text(info.ToolIntent)
	}
	if !info.Alive {
		info.AgentPid = 0
		if ex, ok := host.ReadExit(dir); ok {
			info.Exit = ex.Reason
		}
	}
	if seq, at := host.JournalTail(dir); seq > 0 {
		info.Seq, info.SeqTime = seq, &at
	}
	return info
}

// sessionBusy reports whether the controller runs a turn on the session now.
func (c *Controller) sessionBusy(id string) bool {
	return c.super.Busy(id)
}

func (sc scope) identity() rpc.Whoami {
	return rpc.Whoami{Actor: sc.actor, Admin: sc.admin, Session: sc.session, Project: sc.project, Pool: sc.pool}
}

func forbidden(format string, args ...any) error { return controlapi.Forbidden(format, args...) }
func requireAdmin(sc scope, what string) error   { return controlapi.RequireAdmin(sc.identity(), what) }

func (c *Controller) requireGrant(sc scope, method, what string) error {
	return c.api().RequireGrant(sc.identity(), method, what)
}

func (c *Controller) project(sc scope, asked string) (string, error) {
	return c.api().Project(sc.identity(), asked)
}

func (c *Controller) current(ctx context.Context, sc scope, id string) (string, error) {
	return c.passAPI().Current(ctx, sc.identity(), id)
}

func (c *Controller) currentTicket(ctx context.Context, sc scope, id string) (domain.Ticket, error) {
	return c.passAPI().CurrentTicket(ctx, sc.identity(), id)
}

func (c *Controller) heldClaim(ctx context.Context, sc scope, id string) (store.Claim, error) {
	return c.passAPI().HeldClaim(ctx, sc.identity(), id)
}

func (c *Controller) closeTicketIn(ctx context.Context, cfg *config.Config, sc scope, p rpc.CloseParams) (any, error) {
	return c.passAPI().CloseTicketIn(ctx, cfg, sc.identity(), p)
}

func (c *Controller) countClose(ctx context.Context, t domain.Ticket) {
	c.passAPI().CountClose(ctx, t)
}

func (c *Controller) sessionInfo(ctx context.Context, id string) (rpc.SessionInfo, error) {
	return c.api().SessionInfo(ctx, id)
}

func (c *Controller) closeTicket(ctx context.Context, sc scope, p rpc.CloseParams) (any, error) {
	return c.api().CloseTicket(ctx, sc.identity(), p)
}

func (c *Controller) comment(ctx context.Context, sc scope, p rpc.CommentParams) (any, error) {
	return c.api().Comment(ctx, sc.identity(), p)
}

func (c *Controller) claim(ctx context.Context, sc scope, p rpc.ClaimParams) (any, error) {
	return c.api().Claim(ctx, sc.identity(), p)
}

func (c *Controller) release(ctx context.Context, sc scope, p rpc.ReleaseParams) (any, error) {
	return c.api().Release(ctx, sc.identity(), p)
}

func (c *Controller) sessionList(ctx context.Context, sc scope, p rpc.SessionListParams) (any, error) {
	return c.api().SessionList(ctx, sc.identity(), p)
}

func (c *Controller) ticketGraph(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.api().TicketGraph(ctx, sc.identity(), p)
}

func (c *Controller) runLinks(ctx context.Context, run domain.Ticket, steps []domain.Ticket) ([]string, string, error) {
	return c.api().RunLinks(ctx, run, steps)
}

func (c *Controller) finishTick(start time.Time) { c.passAPI().FinishTick(start) }

// DefaultEventBuffer is the per-subscriber event buffer.
const DefaultEventBuffer = controlapi.DefaultEventBuffer

func (c *Controller) eventsSubscribe(ctx context.Context, sc scope, p rpc.EventsSubscribeParams) (any, error) {
	var emit func(rpc.Event) error
	if sc.peer != nil && sc.peer.conn != nil {
		emit = func(ev rpc.Event) error { return sc.peer.conn.SendNotification(ctx, rpc.NotifyEvent, ev) }
	}
	return c.api().EventsSubscribe(ctx, sc.identity(), p, emit)
}

func (c *Controller) upsert(ctx context.Context, sc scope, p rpc.UpsertParams) (any, error) {
	if err := requireAdmin(sc, "ticket upsert"); err != nil {
		return nil, err
	}
	if p.Key == "" {
		return nil, fmt.Errorf("%w: upsert needs a key", domain.ErrInvalid)
	}
	project, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	p.Project = project
	return c.tickets().Upsert(ctx, sc.actor, p, func(ctx context.Context, p rpc.CloseParams) (domain.Ticket, error) {
		v, err := c.closeTicket(ctx, sc, p)
		if err != nil {
			return domain.Ticket{}, err
		}
		return v.(domain.Ticket), nil
	})
}

func (c *Controller) orphaned(ctx context.Context, cfg *config.Config, project string, limit int) ([]domain.Ticket, error) {
	return c.tickets().Orphaned(ctx, cfg, project, limit)
}

func (c *Controller) writeKeyClaim(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	return c.tickets().WriteKeyClaim(ctx, sc.project, sc.actor, p)
}

func (c *Controller) writeKeyFinish(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	return c.tickets().WriteKeyFinish(ctx, sc.project, p)
}

func (c *Controller) secretScan(_ context.Context, _ scope, p rpc.SecretScanParams) (any, error) {
	return c.tickets().SecretScan(p), nil
}

func (c *Controller) redactWrite(sc scope, what, target string, texts ...*string) {
	c.tickets().RedactWrite(cmp.Or(sc.session, sc.actor), what, target, texts...)
}

func (c *Controller) reportIncidents(ctx context.Context, sc scope, p rpc.IncidentsParams) (any, error) {
	if err := c.requireGrant(sc, "report-incidents", "report incidents"); err != nil {
		return nil, err
	}
	return c.incidents.Report(ctx, c.store, c.now(), p.Since, resolutionCrashed, resolutionStuck)
}
