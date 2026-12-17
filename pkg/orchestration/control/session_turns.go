package control

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/slotprovider"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	// turnEndWrite bounds the turn_end write: it must not hang a runner that is
	// finishing a turn.
	turnEndWrite   = 10 * time.Second
	unclosedReason = "agent turn ended without closing or releasing"
)

// errAgentStuck asks the runner to respawn the host with claims intact.
var errAgentStuck = errors.New("agent stuck busy")

// work claims and prompts tickets until the pool has none for idle_timeout.
// A stale host is refreshed after the first turn that leaves it idle.
func (r *runner) work(ctx context.Context, conn *acp.ClientSideConnection, nc net.Conn, stale bool) error {
	pool, havePool := r.c.config().Pools[r.pool]
	def := defaultIdle
	if pool.Chat() {
		def = defaultChatIdle
	}
	idle := config.Duration(pool.IdleTimeout, def)
	idleSince := r.c.now()
	for {
		// Taken before anything below reads the store (messages, then the
		// claim): work committed after it closes this channel, so the wait
		// at the end of the loop ends at once (JOB-197).
		wake := r.c.sched.ReadyChan(r.pool)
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
		if r.c.sched.Drained(r.pool) && r.idle() {
			return sessionEnd{resolution: resolutionDrained}
		}
		// A cordoned session (#281) finishes what it holds and claims
		// nothing new. Scale and drain cordons then end it; a manual one
		// keeps it open and out of rotation.
		cordon := r.c.sessionCordon(ctx, r.id)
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
				cordon = &domain.Cordon{Reason: domain.CordonTickets, By: "controller", At: r.c.now()}
			}
		}
		t, err := r.claimWork(ctx, pool, cordon)
		switch {
		case errors.Is(err, domain.ErrNoWork):
			if r.delivered.After(idleSince) {
				idleSince = r.delivered
			}
			if havePool && r.c.now().Sub(idleSince) > idle {
				// A manually cordoned session stays for whoever cordoned
				// it; a warm pool keeps min_sessions (or the manual
				// target) open with no work.
				switch {
				case cordon != nil || r.c.keepWarm(ctx, r.pool) || r.holdForJobs(ctx) || r.c.outages.Paused(r.pool):
					idleSince = r.c.now()
				case r.prestarted():
					return r.suspend(nc)
				default:
					return sessionEnd{resolution: resolutionIdle}
				}
			}
			select {
			case <-ctx.Done():
				return r.dropped(conn)
			case <-r.restartWake:
			case <-wake:
			case <-r.c.after(r.c.opt.Poll):
			}
			continue
		case err != nil:
			if ctx.Err() != nil {
				return r.dropped(conn)
			}
			return err
		}
		if r.c.metrics != nil {
			r.c.metrics.Claims.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(r.pool)))
		}
		claimedAt := r.c.now()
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
		idleSince = r.c.now()
	}
}

// claimWork claims a ticket for the runner. Cordons restrict claims to a
// specific ticket. An outage pauses all claims but must not keep a drained
// session open.
func (r *runner) claimWork(ctx context.Context, pool config.Pool, cordon *domain.Cordon) (domain.Ticket, error) {
	var id string
	if cordon != nil {
		id = r.c.cordonedWork(ctx, r.id)
		if id == "" && !r.holdForJobs(ctx) {
			switch cordon.Reason {
			case domain.CordonScale:
				return domain.Ticket{}, sessionEnd{resolution: resolutionScaledDown}
			case domain.CordonDrain:
				return domain.Ticket{}, sessionEnd{resolution: resolutionDrained}
			case domain.CordonTickets:
				return domain.Ticket{}, sessionEnd{resolution: resolutionTicketLimit}
			}
		}
	}
	if pool.Chat() || r.c.outages.Paused(r.pool) || (cordon != nil && id == "") {
		return domain.Ticket{}, domain.ErrNoWork
	}
	if id != "" {
		t, _, err := r.c.store.Claim(ctx, id, r.id, r.c.leaseDur())
		if err != nil && ctx.Err() == nil {
			err = domain.ErrNoWork // closed or reassigned meanwhile; look again
		}
		return t, err
	}
	t, _, err := r.c.store.ClaimNext(ctx, claimNext(r.c.config(), r.pool, r.repo, store.ClaimNext{
		Project: r.project(), Pool: r.pool, Holder: r.id, Lease: r.c.leaseDur(),
	}))
	return t, err
}

func (r *runner) workTicket(ctx context.Context, conn *acp.ClientSideConnection, nc net.Conn, t domain.Ticket) error {
	comments, err := store.Comments(ctx, r.c.store, t.ID)
	if err != nil {
		return err
	}
	r.turnTicket = t.ID
	defer func() { r.turnTicket = "" }()
	text := slotprovider.Prompt(r.c.slotEnv(ctx, t)) + r.ticketPrompt(t, comments)
	interrupted, err := r.interruptible(ctx, conn, turnPrompt{text: text})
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
	return r.unclosed.checkStuck(r.lastStop, r.traffic.Said)
}

func (r *runner) project() string { return r.c.sessionProject(r.ctx, r.id, r.pool) }

// turnPrompt carries all inputs to one turn, including the model-only context
// and the presentation journaled for Desk. Retries reuse these inputs.
type turnPrompt struct {
	text, context         string
	attachments           []acp.ContentBlock
	presentation          *rpc.PromptPresentation
	ticket, model, effort string
	rules                 []string
}

func (p *turnPrompt) prepend(text, contextText string) {
	p.text = text + "\n\n" + p.text
	if p.presentation != nil {
		p.presentation.Context = strings.TrimSpace(p.presentation.Context + "\n\n" + contextText)
	}
}

func (p *turnPrompt) seed(summary string) {
	if summary != "" {
		p.prepend(summary+"\n\n"+host.SummaryEnd, summary)
	}
}

func (p *turnPrompt) prepare(resumed bool, summary string) map[string]any {
	if resumed {
		p.prepend(recoveryNote, recoveryNote)
	}
	p.seed(summary)
	if p.context != "" {
		p.text = strings.TrimSpace(rpc.ContextOpen + "\n" + p.context + "\n" + rpc.ContextClose + "\n\n" + p.text)
	}
	if p.presentation == nil {
		p.presentation = &rpc.PromptPresentation{Version: 1, Context: p.text}
	}
	m := map[string]any{rpc.MetaPresentation: p.presentation}
	if p.ticket != "" {
		m[journal.MetaTicket] = p.ticket
	}
	if len(p.rules) > 0 {
		m["jobshop/rules"] = p.rules
	}
	if p.model != "" {
		m[journal.MetaModel] = p.model
	}
	if p.effort != "" {
		m[journal.MetaEffort] = p.effort
	}
	return m
}

// limitTurn cancels only on a turn timeout. Controller shutdown disconnects
// from the host without interrupting a turn the next controller may adopt.
func (r *runner) limitTurn(ctx context.Context, conn *acp.ClientSideConnection, timeout time.Duration) func() {
	tctx, cancel := context.WithTimeout(ctx, timeout)
	stop := context.AfterFunc(tctx, func() {
		if ctx.Err() == nil {
			_ = conn.Cancel(context.Background(), acp.CancelNotification{SessionId: r.acpID()})
		}
	})
	return func() { stop(); cancel() }
}

// sendPrompt retries the same turn. A lost conversation can be replaced once,
// and only transport failures have a retry cap. Rate limits wait indefinitely.
func (r *runner) sendPrompt(ctx context.Context, conn *acp.ClientSideConnection, p turnPrompt, resumed bool, summary string) (acp.PromptResponse, error) {
	const providerNetRetries = 6
	meta := p.prepare(resumed, summary)
	busyRetries, netRetries := 0, 0
	replaced := false
	backoffBase := r.c.opt.Backoff
	wait := backoffBase
	var res acp.PromptResponse
	var err error
prompt:
	for {
		res, err = conn.Prompt(context.WithoutCancel(ctx), acp.PromptRequest{
			SessionId: r.acpID(),
			Prompt:    append([]acp.ContentBlock{acp.TextBlock(p.text)}, p.attachments...),
			Meta:      meta,
		})
		switch {
		case err == nil || ctx.Err() != nil:
			break prompt
		case !replaced && session.UnknownSession(err):
			replaced = true
			r.log.WarnContext(ctx, "agent does not know the ACP session, starting a new conversation", "acp_session", r.acpID(), "err", err)
			r.lifecycle("acp_session_unknown")
			if err = r.replaceConversation(ctx, conn); err != nil {
				return res, err
			}
			p.seed(r.takeSeed(ctx))
			continue
		case session.AgentBusy(err):
			if busyRetries == 3 {
				return res, errAgentStuck
			}
			busyRetries++
			r.log.WarnContext(ctx, "agent still busy with an earlier prompt, cancelling it", "attempt", busyRetries, "err", err)
			_ = conn.Cancel(context.WithoutCancel(ctx), acp.CancelNotification{SessionId: r.acpID()})
			select {
			case <-ctx.Done():
				return res, ctx.Err()
			case <-r.c.after(backoffBase):
			}
			continue
		case session.ProviderUnreachable(err):
			if netRetries == providerNetRetries {
				break prompt
			}
			netRetries++
			r.log.WarnContext(ctx, "provider unreachable, backing off", "attempt", netRetries, "wait", wait, "err", err)
		case session.RateLimited(err):
			r.log.WarnContext(ctx, "provider rate limited, backing off", "wait", wait, "err", err)
		default:
			break prompt
		}
		r.setBackoff(r.c.now().Add(wait))
		select {
		case <-ctx.Done():
			r.setBackoff(time.Time{})
			return res, ctx.Err()
		case <-r.c.after(wait):
		}
		wait = min(wait*2, 15*backoffBase)
	}
	r.setBackoff(time.Time{})
	if err != nil {
		return res, fmt.Errorf("session/prompt: %w", err)
	}
	return res, nil
}

// turn sends one prompt and waits for the agent to finish it.
func (r *runner) turn(ctx context.Context, conn *acp.ClientSideConnection, prompt turnPrompt) error {
	timeout := config.Duration(r.c.config().Pools[r.pool].TurnTimeout, defaultTurn)
	stop := r.limitTurn(ctx, conn, timeout)
	defer stop()
	resumed, summary := r.takeRecovery(ctx)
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
		if ctx.Err() == nil && r.c.metrics != nil {
			r.c.metrics.Turns.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(
				telemetry.AttrPool.String(r.pool), telemetry.AttrStopReason.String(r.lastStop)))
		}
	}()
	prompt.ticket, prompt.rules = r.turnTicket, r.turnRules
	prompt.model, prompt.effort = r.model, r.effort
	res, err = r.sendPrompt(ctx, conn, prompt, resumed, summary)
	if errors.Is(err, errAgentStuck) {
		// Reconnecting would keep the stuck agent. Respawn and retry the claim.
		r.log.WarnContext(ctx, "agent stuck busy, respawning host", "host_pid", session.HostPid(r.dir))
		r.lifecycle("agent_stuck_busy")
		r.c.stopHost(r.dir)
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
	r.c.indexJournal(ctx, r.id, r.pool, ticketID)
	var remind func(turnPrompt) error
	if ticketID != "" {
		remind = func(p turnPrompt) error { return r.turn(ctx, conn, p) }
	}
	for _, t := range r.unclosed.check(ctx, r.c.store.List, r.id, r.c.now, remind) {
		cl := store.Claim{TicketID: t.ID, Holder: r.id, Fence: t.Fence}
		now := r.c.now()
		history, err := store.History(ctx, r.c.store, t.ID)
		if err != nil {
			history = nil
		}
		_, outage := r.c.outages.Hold(t)
		outcome, deferAfter := unclosedRelease(now, history, outage)
		if _, err := r.c.store.Release(ctx, "", t.ID, &cl, outcome); err != nil {
			continue
		}
		r.unclosed.released()
		if !deferAfter.IsZero() {
			_, _ = r.c.store.Update(ctx, "controller", t.ID, store.Update{DeferUntil: &deferAfter})
		}
		r.log.WarnContext(ctx, "released unclosed ticket", "ticket", t.ID, "failure", !deferAfter.IsZero())
		r.c.stepEvent(ctx, r.c.config(), t)
	}
}

func (r *runner) ticketPrompt(t domain.Ticket, comments []domain.Comment) string {
	parts := r.c.assemblePrompt(r.ctx, r.c.config(), r.turnSpec(turnTicket, &t, true), rpc.PromptPart{Source: "ticket", Text: ticketPromptText("", t, comments)})
	return r.useParts(parts)
}

// turnSpec describes this session's next turn. It takes the pending
// system flag: system rules go out once per host.
func (r *runner) turnSpec(kind string, t *domain.Ticket, poolPrompt bool) promptTurn {
	r.mu.Lock()
	sys := r.systemDue
	r.systemDue = false
	r.mu.Unlock()
	if sys {
		r.saveOwn("clear system rules due", func(f *domain.SessionFields) { f.SystemDue = false })
	}
	return promptTurn{
		session: r.id, pool: r.pool, agent: r.agent, project: r.projectName,
		kind: kind, ticket: t, system: sys, poolPrompt: poolPrompt,
	}
}

// useParts drops rule parts the conversation already holds (#397),
// records which rules the prompt carries and returns its text.
func (r *runner) useParts(parts []rpc.PromptPart) string {
	return joinParts(r.useSend(parts))
}

// useSend is useParts returning the parts to send.
func (r *runner) useSend(parts []rpc.PromptPart) []rpc.PromptPart {
	r.mu.Lock()
	send, all, next := dedupePrompt(r.c.config(), r.injected, parts)
	changed := !maps.Equal(next, r.injected)
	r.injected = next
	r.mu.Unlock()
	if changed {
		r.saveOwn("save injected prompt record", func(f *domain.SessionFields) { f.Injected = next })
	}
	r.c.recordInjected(r.pool, all)
	r.turnRules = ruleNames(send)
	if len(r.turnRules) > 0 {
		r.log.InfoContext(r.ctx, "prompt rules applied", "rules", strings.Join(r.turnRules, ","))
	}
	return send
}

// Turn rows (JOB-184). Whether a session runs a turn is otherwise only the
// runner's memory, and past turns only the session journal, which is too big
// to replay per trace. So a turn leaves a turn_start and a turn_end history
// row on every ticket the session holds in progress. They are written with
// store.Record: the ticket's revision does not move, so they never supersede
// a callback's read set or an if_revision write. A session holding nothing
// (a chat) records nothing.

// recordTurnStart writes turn_start on each ticket the session holds in
// progress and returns their ids, for recordTurnEnd.
func (r *runner) recordTurnStart(ctx context.Context) []string {
	held, err := r.c.store.List(ctx, store.Filter{Holder: r.id, Status: domain.StatusInProgress})
	if err != nil {
		if ctx.Err() == nil {
			r.log.WarnContext(ctx, "turn start: list held tickets", "err", err)
		}
		return nil
	}
	var ids []string
	for _, t := range held {
		if err := r.c.store.Record(ctx, r.id, t.ID, domain.OpTurnStart, struct{}{}); err != nil {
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
		if err := r.c.store.Record(wctx, r.id, id, domain.OpTurnEnd, domain.TurnDiff{Stop: stop}); err != nil && !errors.Is(err, domain.ErrNotFound) {
			r.log.WarnContext(ctx, "turn end: record", "ticket", id, "err", err)
		}
	}
}

// unclosedState tracks consecutive releases on one host. Ticket history still
// bounds repeated releases across controller restarts.
type unclosedState struct{ releases int }

// check returns the tickets to release. A ticket turn gets one reminder
// and a fresh read, since the agent may have closed or released its claim.
func (u *unclosedState) check(ctx context.Context, list ticketLister, id string, now func() time.Time, remind func(turnPrompt) error) []domain.Ticket {
	held, err := promptable(ctx, list, id, now)
	if err != nil {
		return nil
	}
	if len(held) == 0 {
		u.releases = 0
		return nil
	}
	if remind != nil {
		if err := remind(turnPrompt{text: unclosedReminder(ticketIDs(held))}); err != nil {
			return nil
		}
		if held, err = promptable(ctx, list, id, now); err != nil {
			return nil
		}
	}
	return held
}

// released counts only successful releases, never lost claim races.
func (u *unclosedState) released() { u.releases++ }

// checkStuck detects repeated turns without ticket closure.
func (u *unclosedState) checkStuck(stop string, said func() string) error {
	if u.releases < 2 {
		return nil
	}
	return sessionEnd{resolution: resolutionStuck, reason: fmt.Sprintf("%d turns in a row ended without closing or releasing; %s", u.releases, turnEndReason(stop, said()))}
}

// promptable lists the in-progress tickets the session holds, except
// those deferred into the future (#664): ClaimNext never prompts the
// session with one, so a turn cannot be expected to close it. Without
// this, a ticket claimed for the session by id while a turn was ending
// got the unclosed reminder and the agent closed it.
func promptable(ctx context.Context, list ticketLister, id string, now func() time.Time) ([]domain.Ticket, error) {
	held, err := list(ctx, store.Filter{Holder: id, Status: domain.StatusInProgress})
	if err != nil {
		return nil, err
	}
	at := now()
	return slices.DeleteFunc(held, func(t domain.Ticket) bool { return t.DeferUntil.After(at) }), nil
}

// turnEndReason describes how the last turn ended, for the stuck reason.
func turnEndReason(stop, said string) string {
	said = strings.Join(strings.Fields(said), " ")
	if n := len(said); n > 200 {
		said = "..." + said[n-200:]
	}
	if stop == "" {
		stop = "unknown"
	}
	if said == "" {
		return "last turn stop_reason " + stop
	}
	return fmt.Sprintf("last turn stop_reason %s, agent said: %q", stop, said)
}

// unclosedRelease defers the first release or any release during an outage.
// A repeat counts toward the retry limit, so defer it after the release.
func unclosedRelease(now time.Time, history []store.HistoryEntry, outage bool) (store.Outcome, time.Time) {
	until := now.Add(10 * time.Minute)
	if !outage {
		for _, h := range history {
			if h.Op == "release" && strings.Contains(string(h.Diff), unclosedReason) {
				return store.Outcome{Reason: unclosedReason}, until
			}
		}
	}
	return store.Outcome{Reason: unclosedReason, Until: until}, time.Time{}
}

// ticketIDs lists the claims in delivery or reminder order.
func ticketIDs(ts []domain.Ticket) string {
	s := make([]string, len(ts))
	for i, t := range ts {
		s[i] = t.ID
	}
	return strings.Join(s, ", ")
}
