package control

import (
	"context"
	"encoding/json"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/conversation/service"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Only session.subscribe needs the socket. Internal calls keep the caller's identity.
func conversationScope(w rpc.Whoami) scope {
	return scope{actor: w.Actor, admin: w.Admin, session: w.Session, project: w.Project, pool: w.Pool}
}

func scopedCall[P, R any](f func(context.Context, scope, P) (R, error)) func(context.Context, rpc.Whoami, P) (R, error) {
	return func(ctx context.Context, w rpc.Whoami, p P) (R, error) { return f(ctx, conversationScope(w), p) }
}

func (c *Controller) conversations() *service.Service {
	return c.services.chats.get(func() *service.Service { return newConversationService(c) })
}

// Bind callbacks once. Passes supply their snapshot, while RPCs read the live config.
func newConversationService(c *Controller) *service.Service {
	s := &service.Service{
		Store: c.store, Root: c.root, Log: c.log, Config: c.config, Now: c.now, LeaseDur: c.leaseDur,
		Source:   func(cfg *config.Config) attention.Source { return attentionSource{c, cfg} },
		EditMeta: c.tickets().EditMeta, SetPackMeta: c.tickets().SetPackMeta,
		RequireGrant: func(w rpc.Whoami, method, what string) error {
			return c.requireGrant(conversationScope(w), method, what)
		},
		RedactWrite: func(w rpc.Whoami, what, target string, texts ...*string) {
			c.redactWrite(conversationScope(w), what, target, texts...)
		},
		CloseTicket: func(ctx context.Context, cfg *config.Config, w rpc.Whoami, p rpc.CloseParams) (any, error) {
			return c.closeTicketIn(ctx, cfg, conversationScope(w), p)
		},
		Sessions: service.Sessions{
			Start: func(ctx context.Context, cfg *config.Config, actor, pool, key string) (domain.Ticket, error) {
				p := cfg.Pools[pool]
				return c.newSession(ctx, cfg, actor, p.Project, pool, p.Agent, key, pool+" "+key, "", "")
			},
			Restore: func(t domain.Ticket) error {
				if err := c.openSession(t); err != nil {
					return err
				}
				c.drive(c.config(), t)
				return nil
			},
			Close: scopedCall(c.sessionCloseRPC), Info: c.sessionInfo, Load: c.loadSession,
			UpdateFields: c.updateSessionFields, SetDisplayName: c.setDisplayName, Notify: c.notifySession,
			Counted: countedSessions, Draining: c.super.drain.Load, Wake: c.super.wakeRunner,
			Watch: c.super.watch, Watched: c.super.watched, IsReadOnly: c.super.isReadOnly, SetReadOnly: c.super.setReadOnly,
		},
		Stream: service.Stream{Clock: c.clk, Redactor: func(id string) *redact.Redactor { return c.redactor(sessionEnv(c.root.SessionDir(id))) }},
		Workflow: service.Workflow{
			LoadRun: c.loadRun, SetRunState: c.setRunState, SettleEscalations: c.settleEscalations, RunResult: c.runResult,
			RunResume: scopedCall(c.runResume), RunCancel: scopedCall(c.runCancel), PoolUnquarantine: scopedCall(c.poolUnquarantine),
			ProbeNow: c.outages.ProbeNow, WaitAdd: scopedCall(c.waitAdd), WaitClear: scopedCall(c.waitClear), WithWait: withWait,
			FollowsLive: hooks.FollowsLive, PromptCommentSize: promptCommentSize, Record: c.record, EscalatePool: c.escalatePool,
			ReviewFinding: func(ctx context.Context, step domain.Ticket, findings string) {
				c.record(ctx, domain.LearningCorrection, step, knowledge.ReviewFindingPrefix+knowledge.StepName(ctx, c.store, step)+": "+findings, "")
			},
		},
		Issues: service.Issues{
			RefNumber: github.RefNumber, GitHubWrite: c.githubWrite, IsNotFound: github.IsNotFound,
			ApproveLinear: c.approveLinear, RejectLinear: c.rejectLinear, LinearIntakeState: c.linearIntakeState,
			CountClose: c.countClose, WakeWaits: c.waits.All,
		},
		Reports: service.Reports{
			Current: scopedCall(c.current), HeldClaim: scopedCall(c.heldClaim), BlockedLabel: blockedLabel,
			RecordAnswer: c.recordAnswer, WakeQuestionClosed: c.wakeQuestionClosed,
			Unblock: func(ctx context.Context, qt domain.Ticket) { c.linearSvc().Unblock(ctx, qt) },
		},
	}
	if c.events != nil {
		s.Stream.Watch, s.Stream.Publish = c.events.Watch, c.events.Publish
	}
	return s
}

const (
	grantQuestionAnswer  = service.GrantQuestionAnswer
	grantDecisionResolve = service.GrantDecisionResolve
	grantTicketUndefer   = service.GrantTicketUndefer
	targetLabel          = attention.TargetLabel
	reportMetaPack       = conversation.ReportPack
	resolutionAnswered   = question.Resolution
	questionTo           = question.To
	runMetaPack          = domain.MetaRun
	deskMetaPack         = domain.MetaDesk
	escalationKeyPrefix  = conversation.EscalationPrefix
)

// EscalationMeta is meta.escalation.
type EscalationMeta = conversation.Escalation

func metaMap(raw json.RawMessage) map[string]json.RawMessage { return domain.MetaMap(raw) }
func escalationMeta(t domain.Ticket) (EscalationMeta, bool)  { return conversation.EscalationOf(t) }
func reportOf(t domain.Ticket) (conversation.Report, bool)   { return conversation.ReportOf(t) }
func questionOf(t domain.Ticket) (question.Meta, bool)       { return question.Of(t) }
func redactEvent(r *redact.Redactor, ev *rpc.SessionEvent)   { service.RedactEvent(r, ev) }

func (c *Controller) sessionSubscribe(ctx context.Context, sc scope, p rpc.SessionSubscribeParams) (any, error) {
	var notify func(rpc.SessionEvent) error
	if sc.peer != nil && sc.peer.conn != nil {
		notify = func(ev rpc.SessionEvent) error { return sc.peer.conn.SendNotification(ctx, rpc.NotifySessionEvent, ev) }
	}
	return c.conversations().SessionSubscribe(ctx, sc.identity(), p, notify)
}

// Serialize the needs_human transition with other run state changes.
func (c *Controller) escalateRun(ctx context.Context, cfg *config.Config, runID string) bool {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	return c.conversations().EscalateRun(ctx, cfg, runID)
}

func (c *Controller) attention(ctx context.Context, sc scope, p struct{}) (any, error) {
	return c.conversations().Attention(ctx, sc.identity(), p)
}

func (c *Controller) attentionItems(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	return c.conversations().AttentionItems(ctx, cfg)
}

func (c *Controller) attentionAnswer(ctx context.Context, sc scope, p rpc.AttentionAnswerParams) (any, error) {
	return c.conversations().AttentionAnswer(ctx, sc.identity(), p)
}

func (c *Controller) attentionChat(ctx context.Context, sc scope, p rpc.AttentionChatParams) (any, error) {
	return c.conversations().AttentionChat(ctx, sc.identity(), p)
}

func (c *Controller) recordAttentionChat(ctx context.Context, id, key string) error {
	return c.conversations().RecordAttentionChat(ctx, id, key)
}

func (c *Controller) recordAttentionSummary(ctx context.Context, session, said string) {
	c.conversations().RecordAttentionSummary(ctx, session, said)
}

func (c *Controller) sweepAttentionChats(ctx context.Context, cfg *config.Config) {
	c.conversations().SweepAttentionChats(ctx, cfg)
}

func (c *Controller) checkReadOnly(sc scope, method string) error {
	return c.conversations().CheckReadOnly(sc.identity(), method)
}

func (c *Controller) sessionSend(ctx context.Context, sc scope, p rpc.SessionSendParams) (any, error) {
	return c.conversations().SessionSend(ctx, sc.identity(), p)
}

func (c *Controller) openSessionTicket(ctx context.Context, id string) (domain.Ticket, error) {
	return c.conversations().OpenSessionTicket(ctx, id)
}

func (c *Controller) humanSlot(ctx context.Context, cfg *config.Config, pool string) error {
	return c.conversations().HumanSlot(ctx, cfg, pool)
}

func (c *Controller) attachmentDir(session string) string {
	return c.conversations().AttachmentDir(session)
}

func (c *Controller) decisionResolve(ctx context.Context, sc scope, p rpc.DecisionResolveParams) (any, error) {
	return c.conversations().DecisionResolve(ctx, sc.identity(), p)
}

func (c *Controller) ticketUndefer(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	return c.conversations().TicketUndefer(ctx, sc.identity(), p)
}

func (c *Controller) chatManage(ctx context.Context, sc scope, p rpc.ChatManageParams) (any, error) {
	return c.conversations().ChatManage(ctx, sc.identity(), p)
}

func (c *Controller) deskCommand(ctx context.Context, sc scope, p rpc.DeskCommandParams) (any, error) {
	return c.conversations().DeskCommand(ctx, sc.identity(), p)
}

func (c *Controller) updateEscalationMeta(ctx context.Context, id string, fn func(domain.Ticket, *EscalationMeta, bool) error) (domain.Ticket, error) {
	return c.conversations().UpdateEscalationMeta(ctx, id, fn)
}

func (c *Controller) ensureEscalationChat(ctx context.Context, cfg *config.Config, t domain.Ticket) {
	c.conversations().EnsureEscalationChat(ctx, cfg, t)
}

func (c *Controller) escalationClosed(ctx context.Context, t domain.Ticket) {
	c.conversations().EscalationClosed(ctx, t)
}

func (c *Controller) holdChat(ctx context.Context, id string) {
	c.conversations().HoldChat(ctx, id)
}

func (c *Controller) sweepEscalationChats(ctx context.Context, cfg *config.Config) {
	c.conversations().SweepEscalationChats(ctx, cfg)
}

func (c *Controller) checkInterrupt(ctx context.Context, to string) error {
	return c.conversations().CheckInterrupt(ctx, to)
}

func (c *Controller) answerDelivered(ctx context.Context, msgs []domain.Ticket) {
	c.conversations().AnswerDelivered(ctx, msgs)
}

func (c *Controller) questionChatOpen(ctx context.Context, s domain.Ticket, f domain.SessionFields) bool {
	return c.conversations().QuestionChatOpen(ctx, s, f)
}

func (c *Controller) report(ctx context.Context, sc scope, p rpc.ReportParams) (any, error) {
	return c.conversations().Report(ctx, sc.identity(), p)
}

func (c *Controller) answerQuestion(ctx context.Context, sc scope, p rpc.AnswerParams) (any, error) {
	return c.conversations().AnswerQuestion(ctx, sc.identity(), p)
}

func (c *Controller) closeRequestChanges(ctx context.Context, cfg *config.Config, sc scope, id string, cl *store.Claim, findings string) (domain.Ticket, error) {
	return c.conversations().CloseRequestChanges(ctx, cfg, sc.identity(), id, cl, findings)
}
