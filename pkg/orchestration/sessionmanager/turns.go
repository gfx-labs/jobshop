package sessionmanager

import (
	"context"
	"errors"
	"maps"
	"net"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// work claims and prompts tickets until the pool has none for idle_timeout.
// A stale host is refreshed after the first turn that leaves it idle.
func (r *runner) work(ctx context.Context, conn *acp.ClientSideConnection, nc net.Conn, stale bool) error {
	pool, havePool := r.c.Config().Pools[r.pool]
	def := defaultIdle
	if pool.Chat() {
		def = defaultChatIdle
	}
	idle := config.Duration(pool.IdleTimeout, def)
	idleSince := r.c.Clock.Now()
	for {
		// Taken before anything below reads the store (messages, then the
		// claim): work committed after it closes this channel, so the wait
		// at the end of the loop ends at once (JOB-197).
		wake := r.c.Scheduler.ReadyChan(r.pool)
		if r.wantsRestart() {
			return r.restart(nc)
		}
		if r.worktreeMissing() {
			// Every tool call fails in a deleted cwd, so turns would only
			// claim and drop tickets. Respawning recreates the worktree
			// (spawnHost) and keeps the conversation and claims.
			r.log.WarnContext(ctx, "session worktree missing, respawning host",
				"caller", "runner.worktreeMissing", "host_pid", session.HostPid(r.dir))
			r.lifecycle("worktree_missing")
			return r.respawn(nc)
		}
		// Config options (#304) change only between turns: jcode refuses
		// a change while a prompt runs. A reload or `session config`
		// shows up here before the next message or claim.
		if err := r.applyConfig(ctx, conn); err != nil {
			return err
		}
		// A backoff the previous controller left is honored before any
		// prompt (JOB-196).
		if err := r.waitBackoff(ctx, conn); err != nil {
			return err
		}
		if r.wantsRestart() {
			continue
		}
		// Queued messages go before the next claim, so also after each turn.
		if err := r.deliver(ctx, conn); err != nil {
			return err
		}
		// The env a new host would get can change while this one is live
		// (a deploy restarts the controller with a new binary, a reload
		// changes agent env). Re-check between turns so the next turn runs
		// in the current env; refresh keeps the conversation and claims.
		if r.currentEnvStale() {
			return r.refresh(nc)
		}
		if r.c.Scheduler.Drained(r.pool) && r.idle() {
			return sessionrun.End{Resolution: resolutionDrained}
		}
		// A cordoned session (#281) finishes what it holds and claims
		// nothing new. Scale and drain cordons then end it; a manual one
		// keeps it open and out of rotation.
		cordon := r.c.SessionCordon(ctx, r.id)
		if pool.MaxTickets > 0 {
			// A single-use session (JOB-189) counts the ticket it closed. One
			// it released onto a wait or a timed defer that hands it back
			// parks the session: suspended, in no slot count.
			if r.settleClaimed(ctx) {
				if pt := r.parkedTicket(ctx); pt != "" {
					return r.park(nc, pt)
				}
			}
			if cordon == nil && r.ticketsWorked(ctx) >= pool.MaxTickets {
				cordon = &domain.Cordon{Reason: domain.CordonTickets, By: "controller", At: r.c.Clock.Now()}
			}
		}
		t, err := r.claimWork(ctx, pool, cordon)
		switch {
		case errors.Is(err, domain.ErrNoWork):
			if r.delivered.After(idleSince) {
				idleSince = r.delivered
			}
			if havePool && r.c.Clock.Now().Sub(idleSince) > idle {
				// A manually cordoned session stays for whoever cordoned
				// it; a warm pool keeps min_sessions (or the manual
				// target) open with no work.
				switch {
				case cordon != nil || r.c.KeepWarm(ctx, r.pool) || r.holdForJobs(ctx) || r.c.Outages.Paused(r.pool):
					idleSince = r.c.Clock.Now()
				case r.prestarted():
					return r.suspend(nc)
				default:
					return sessionrun.End{Resolution: resolutionIdle}
				}
			}
			select {
			case <-ctx.Done():
				return r.dropped(conn)
			case <-r.restartWake:
			case <-wake:
			case <-r.c.Clock.After(r.c.Options.Poll):
			}
			continue
		case err != nil:
			if ctx.Err() != nil {
				return r.dropped(conn)
			}
			return err
		}
		r.c.Metrics.Claims.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool)))
		claimedAt := r.c.Clock.Now()
		r.saveOwn("record claim time", func(f *domain.SessionFields) { f.LastClaim = &claimedAt })
		if pool.MaxTickets > 0 {
			r.markClaimed(ctx, t.ID)
		}
		if err := r.workTicket(ctx, conn, nc, t); err != nil {
			return err
		}
		if stale && r.idle() {
			return r.refresh(nc)
		}
		idleSince = r.c.Clock.Now()
	}
}

// Cordons restrict claims to a specific ticket. An outage pauses all claims
// but must not keep a drained session open.
func (r *runner) claimWork(ctx context.Context, pool config.Pool, cordon *domain.Cordon) (domain.Ticket, error) {
	var id string
	if cordon != nil {
		id = r.c.cordonedWork(ctx, r.id)
		if id == "" && !r.holdForJobs(ctx) {
			switch cordon.Reason {
			case domain.CordonScale:
				return domain.Ticket{}, sessionrun.End{Resolution: resolutionScaledDown}
			case domain.CordonDrain:
				return domain.Ticket{}, sessionrun.End{Resolution: resolutionDrained}
			case domain.CordonTickets:
				return domain.Ticket{}, sessionrun.End{Resolution: resolutionTicketLimit}
			}
		}
	}
	if pool.Chat() || r.c.Outages.Paused(r.pool) || (cordon != nil && id == "") {
		return domain.Ticket{}, domain.ErrNoWork
	}
	if id != "" {
		t, _, err := r.c.Store.Claim(ctx, id, r.id, r.c.LeaseDur())
		if err != nil && ctx.Err() == nil {
			err = domain.ErrNoWork // closed or reassigned meanwhile; look again
		}
		return t, err
	}
	t, _, err := r.c.Store.ClaimNext(ctx, ClaimNext(r.c.Config(), r.pool, r.repo, store.ClaimNext{
		Project: r.project(), Pool: r.pool, Holder: r.id, Lease: r.c.LeaseDur(),
	}))
	return t, err
}

func (r *runner) workTicket(ctx context.Context, conn *acp.ClientSideConnection, nc net.Conn, t domain.Ticket) error {
	comments, err := store.Comments(ctx, r.c.Store, t.ID)
	if err != nil {
		return err
	}
	r.turnTicket = t.ID
	defer func() { r.turnTicket = "" }()
	text := slotprovider.Prompt(r.c.SlotEnv(ctx, t)) + r.ticketPrompt(t, comments)
	interrupted, err := r.interruptible(ctx, conn, sessionrun.Prompt{Text: text})
	if err != nil {
		return err
	}
	if r.wantsRestart() {
		return r.restart(nc) // keep the claim for the restarted host
	}
	if interrupted {
		if err := r.deliver(ctx, conn); err != nil {
			return err
		}
	}
	r.afterTurn(ctx, conn, t.ID)
	return r.unclosed.CheckStuck(r.lastStop, r.traffic.Said)
}

func (r *runner) project() string { return r.c.project(r.ctx, r.id, r.pool) }

func (c *Manager) project(ctx context.Context, id, pool string) string {
	if p, ok := c.Config().Pools[pool]; ok {
		return p.Project
	}
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return c.Config().DefaultProject
	}
	return t.Project
}

// turn sends one prompt and waits for the agent to finish it.
func (r *runner) turn(ctx context.Context, conn *acp.ClientSideConnection, prompt sessionrun.Prompt) error {
	agent := sessionrun.Agent{
		Conn: conn, SessionID: r.acpID, SetBackoff: r.setBackoff,
		Log: r.log, Clock: r.c.Clock, Backoff: r.c.Options.Backoff,
		Replace: func() (string, error) {
			r.lifecycle("acp_session_unknown")
			if err := r.replaceConversation(ctx, conn); err != nil {
				return "", err
			}
			return r.conversation.TakeSeed(ctx), nil
		},
	}
	timeout := config.Duration(r.c.Config().Pools[r.pool].TurnTimeout, defaultTurn)
	stop := agent.LimitTurn(ctx, timeout)
	defer stop()
	resumed, summary := r.conversation.TakeRecovery(ctx)
	var res acp.PromptResponse
	var err error
	r.traffic.Reset()
	r.turning.Store(true)
	turned := r.recordTurnStart(ctx)
	defer func() {
		r.lastStop = string(res.StopReason)
		if err != nil {
			r.lastStop = "error"
		}
		r.recordTurnEnd(ctx, turned, r.lastStop)
		r.turning.Store(false)
		// Count once after retries. A shutdown is not a turn outcome.
		if ctx.Err() == nil {
			r.c.Metrics.Turns.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(
				telemetry.AttrPool.String(r.pool), telemetry.AttrStopReason.String(r.lastStop)))
		}
	}()
	prompt.Ticket, prompt.Rules = r.turnTicket, r.turnRules
	prompt.Model, prompt.Effort = r.conversation.Model, r.conversation.Effort
	res, err = agent.Send(ctx, prompt, resumed, summary)
	if errors.Is(err, sessionrun.ErrAgentStuck) {
		// Reconnecting would keep the stuck agent. Respawn and retry the claim.
		r.log.WarnContext(ctx, "agent stuck busy, respawning host", "host_pid", session.HostPid(r.dir))
		r.lifecycle("agent_stuck_busy")
		r.c.StopHost(r.dir)
		return errRefresh
	}
	if err != nil {
		if ctx.Err() != nil {
			return r.dropped(conn)
		}
		return err
	}
	r.log.InfoContext(ctx, "turn finished", "stop_reason", res.StopReason)
	return nil
}

// afterTurn records the turn and commits any outstanding claim releases.
func (r *runner) afterTurn(ctx context.Context, conn *acp.ClientSideConnection, ticketID string) {
	r.c.IndexJournal(ctx, r.id, r.pool, ticketID)
	var remind func(sessionrun.Prompt) error
	if ticketID != "" {
		remind = func(p sessionrun.Prompt) error { return r.turn(ctx, conn, p) }
	}
	for _, t := range r.unclosed.Check(ctx, r.c.Store.List, r.id, r.c.Clock.Now, remind) {
		cl := store.Claim{TicketID: t.ID, Holder: r.id, Fence: t.Fence}
		now := r.c.Clock.Now()
		history, err := store.History(ctx, r.c.Store, t.ID)
		if err != nil {
			history = nil
		}
		_, outage := r.c.Outages.Hold(t)
		outcome, deferAfter := sessionrun.UnclosedRelease(now, history, outage)
		if _, err := r.c.Store.Release(ctx, "", t.ID, &cl, outcome); err != nil {
			continue
		}
		r.unclosed.Released()
		if !deferAfter.IsZero() {
			_, _ = r.c.Store.Update(ctx, "controller", t.ID, store.Update{DeferUntil: &deferAfter})
		}
		r.log.WarnContext(ctx, "released unclosed ticket", "ticket", t.ID, "failure", !deferAfter.IsZero())
		r.c.StepEvent(ctx, r.c.Config(), t)
	}
}

func (r *runner) ticketPrompt(t domain.Ticket, comments []domain.Comment) string {
	parts := r.c.Assemble(r.ctx, r.turnSpec(turnTicket, &t, true), PromptPart{Source: "ticket", Text: TicketPromptText("", t, comments)})
	return r.useParts(parts)
}

// turnSpec describes this session's next turn. It takes the pending
// system flag: system rules go out once per host.
func (r *runner) turnSpec(kind string, t *domain.Ticket, poolPrompt bool) sessionrun.Turn {
	r.mu.Lock()
	sys := r.systemDue
	r.systemDue = false
	r.mu.Unlock()
	if sys {
		r.saveOwn("clear system rules due", func(f *domain.SessionFields) { f.SystemDue = false })
	}
	return sessionrun.Turn{
		Session: r.id, Pool: r.pool, Agent: r.agent, Project: r.projectName,
		Kind: kind, Ticket: t, System: sys, PoolPrompt: poolPrompt,
	}
}

// useParts drops rule parts the conversation already holds (#397),
// records which rules the prompt carries and returns its text.
func (r *runner) useParts(parts []PromptPart) string {
	return sessionrun.JoinParts(r.useSend(parts))
}

// useSend is useParts returning the parts to send.
func (r *runner) useSend(parts []PromptPart) []PromptPart {
	r.mu.Lock()
	send, all, next := sessionrun.Dedupe(r.c.Config(), r.injected, parts)
	changed := !maps.Equal(next, r.injected)
	r.injected = next
	r.mu.Unlock()
	if changed {
		r.saveOwn("save injected prompt record", func(f *domain.SessionFields) { f.Injected = next })
	}
	r.c.recordInjected(r.pool, all)
	r.turnRules = sessionrun.RuleNames(send)
	if len(r.turnRules) > 0 {
		r.log.InfoContext(r.ctx, "prompt rules applied", "rules", strings.Join(r.turnRules, ","))
	}
	return send
}

// TicketPromptText includes outstanding review findings alongside recent comments.
func TicketPromptText(poolPrompt string, t domain.Ticket, comments []domain.Comment) string {
	return sessionrun.TicketPrompt(poolPrompt, t, comments, changesPrompt(t))
}

// Turn rows (JOB-184). Whether a session runs a turn is otherwise only the
// runner's memory, and past turns only the session journal, which is too big
// to replay per trace. So a turn leaves a turn_start and a turn_end history
// row on every ticket the session holds in progress. They are written with
// store.Record: the ticket's revision does not move, so they never supersede
// a callback's read set or an if_revision write. A session holding nothing
// (a chat) records nothing.

// turnEndWrite bounds the turn_end write: it must not hang a runner that is
// finishing a turn.
const turnEndWrite = 10 * time.Second

// recordTurnStart writes turn_start on each ticket the session holds in
// progress and returns their ids, for recordTurnEnd.
func (r *runner) recordTurnStart(ctx context.Context) []string {
	held, err := r.c.Store.List(ctx, store.Filter{Holder: r.id, Status: domain.StatusInProgress})
	if err != nil {
		if ctx.Err() == nil {
			r.log.WarnContext(ctx, "turn start: list held tickets", "err", err)
		}
		return nil
	}
	var ids []string
	for _, t := range held {
		if err := r.c.Store.Record(ctx, r.id, t.ID, domain.OpTurnStart, struct{}{}); err != nil {
			if ctx.Err() == nil && !errors.Is(err, domain.ErrNotFound) {
				r.log.WarnContext(ctx, "turn start: record", "ticket", t.ID, "err", err)
			}
			continue
		}
		ids = append(ids, t.ID)
	}
	return ids
}

// recordTurnEnd writes turn_end with the stop reason on the tickets that
// got the turn_start, also those the turn closed or released. A lost
// connection (ctx done) writes nothing: the turn did not end, the
// controller did, and the timeline bounds it by the next turn or the claim.
func (r *runner) recordTurnEnd(ctx context.Context, ids []string, stop string) {
	if len(ids) == 0 || ctx.Err() != nil {
		return
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), turnEndWrite)
	defer cancel()
	for _, id := range ids {
		if err := r.c.Store.Record(wctx, r.id, id, domain.OpTurnEnd, domain.TurnDiff{Stop: stop}); err != nil && !errors.Is(err, domain.ErrNotFound) {
			r.log.WarnContext(ctx, "turn end: record", "ticket", id, "err", err)
		}
	}
}
