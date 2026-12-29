package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// The attention projection lives in pkg/conversation/attention (JOB-147).
// The controller supplies subsystem and health snapshots for a single config.

const (
	questionLabel = attention.QuestionLabel
	proposedLabel = attention.ProposedLabel
	deskMetaPack  = domain.MetaDesk

	// Project-scoped pool grants for acting on planner proposals and deferrals.
	grantDecisionResolve = "decision-resolve"
	grantTicketUndefer   = "ticket-undefer"
)

// attention lists only what waits on a human, across all projects,
// oldest first (#185). Empty when healthy.
func (c *Controller) attention(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, "attention", "attention"); err != nil {
		return nil, err
	}
	items, err := c.attentionItems(ctx, c.config())
	if err != nil {
		return nil, err
	}
	if sc.limited() {
		// Host items (pools, resources, config) have no project and stay hidden.
		items = slices.DeleteFunc(items, func(it rpc.AttentionItem) bool { return !sc.sees(it.Project) })
	}
	return rpc.AttentionResult{Items: items}, nil
}

// attentionItems projects outstanding choices under a single config snapshot.
func (c *Controller) attentionItems(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	return attention.Build(ctx, attentionSource{c: c, cfg: cfg})
}

// attentionSource is the controller as attention.Source. cfg is the
// config the caller holds, so one pass reads one config. When decisionsOnly
// is set, host rows (resources, ingest, journal lag, stale tickets, pools,
// config) are skipped so status.summary pays no extra reads for them.
type attentionSource struct {
	c             *Controller
	cfg           *config.Config
	decisionsOnly bool
}

func (s attentionSource) Now() time.Time { return s.c.now() }

func (s attentionSource) Ticket(ctx context.Context, id string) (domain.Ticket, error) {
	return s.c.store.Get(ctx, id)
}

func (s attentionSource) Steps(ctx context.Context, run string) ([]domain.Ticket, error) {
	return store.Children(ctx, s.c.store, run)
}

func (s attentionSource) LabeledOpen(ctx context.Context, label string) ([]domain.Ticket, error) {
	return triggers.LabeledOpen(ctx, s.c.store, label)
}

func (s attentionSource) NeedsHumanRuns(ctx context.Context) ([]domain.Ticket, error) {
	return s.c.store.List(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunNeedsHuman, Order: store.OrderNewest, Limit: math.MaxInt32})
}

func (s attentionSource) TimedOut(ctx context.Context) ([]attention.Waiting, error) {
	ts, err := s.c.waiting(ctx, "")
	if err != nil {
		return nil, err
	}
	var out []attention.Waiting
	for _, t := range ts {
		if w := waitOf(t); !w.Timeout.IsZero() && !s.c.now().Before(w.Timeout) {
			out = append(out, attention.Waiting{Ticket: t, Wait: w})
		}
	}
	return out, nil
}

// Subsystems are the rows the resource, ingest and journal shipping
// subsystems own.
func (s attentionSource) Subsystems(ctx context.Context) ([]rpc.AttentionItem, error) {
	if s.decisionsOnly {
		return nil, nil
	}
	items, err := s.c.resourceAttention(ctx, s.cfg)
	if err != nil {
		return nil, err
	}
	ing, err := s.c.ingestAttention(ctx, s.cfg)
	if err != nil {
		return nil, err
	}
	items = append(items, ing...)
	return append(items, s.c.shipper().LagAttention(s.cfg)...), nil
}

func (s attentionSource) Stale(ctx context.Context) ([]rpc.AttentionItem, error) {
	if s.decisionsOnly {
		return nil, nil
	}
	return s.c.staleAttention(ctx, s.cfg)
}

func (s attentionSource) Health() attention.Health {
	if s.decisionsOnly {
		return attention.Health{}
	}
	c := s.c
	health := c.sched.Health(c.now())
	configHealth := c.configWatch.Health()
	h := attention.Health{
		Started: c.started, ConfigErr: configHealth.ConfigErr, ConfigErrAt: configHealth.ConfigErrAt,
		WatchErr: configHealth.WatchErr, WatchErrAt: configHealth.WatchErrAt,
		Quarantined: health.Quarantined, PausedFor: scaleplan.PoolPause,
	}

	for pool, pause := range health.Paused {
		h.Paused = append(h.Paused, attention.Pause{Pool: pool, Until: pause.Until, Why: pause.Why})
	}
	h.Outages = c.outages.Health()
	return h
}

// attentionActions describes an item's choices (pkg/conversation/attention).
// It only reads, so supervisor reads cannot mutate work.
func (c *Controller) attentionActions(ctx context.Context, it rpc.AttentionItem) []attention.Action {
	return attention.Actions(ctx, attentionSource{c: c}, it)
}

// executeAttention uses the validated operator identity for every action.
func (c *Controller) executeAttention(ctx context.Context, sc scope, a attention.Action, note string) error {
	var err error
	switch a.Verb {
	case attention.VerbQuestion:
		_, err = c.answerQuestion(ctx, sc, rpc.AnswerParams{ID: a.Target, Option: a.Option.ID, Text: note})
	case attention.VerbDecision:
		_, err = c.decisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: a.Target, Action: a.Step})
	case attention.VerbResume:
		_, err = c.runResume(ctx, sc, rpc.RunResumeParams{ID: a.Target, Step: a.Step})
	case attention.VerbCancel:
		_, err = c.runCancel(ctx, sc, rpc.RunCancelParams{ID: a.Target})
	case attention.VerbUnquarantine:
		_, err = c.poolUnquarantine(ctx, sc, rpc.PoolParams{Pool: a.Target})
	case attention.VerbProbe:
		err = c.outages.ProbeNow(a.Target, c.now())
	case attention.VerbClear:
		_, err = c.waitClear(ctx, sc, rpc.WaitClearParams{ID: a.Target, Reason: "operator decision"})
	case attention.VerbGuard:
		_, err = c.closeTicketIn(ctx, c.config(), sc, rpc.CloseParams{ID: a.Target, Resolution: a.Step})
	case attention.VerbExtend:
		current, getErr := c.store.Get(ctx, a.Target)
		if getErr != nil {
			return getErr
		}
		w := domain.WaitOf(current)
		if w == nil {
			return fmt.Errorf("%w: wait already cleared", domain.ErrConflict)
		}
		w.Timeout, w.TimedOut = c.now().Add(time.Hour), false
		fields, fieldErr := withWait(current, w)
		if fieldErr != nil {
			return fieldErr
		}
		_, err = c.store.Update(ctx, sc.actor, current.ID, store.Update{Fields: fields, IfRevision: current.Revision})
		if err == nil {
			err = store.RemoveLabel(ctx, c.store, sc.actor, current.ID, attention.NeedsHumanLabel)
		}
	}
	return err
}

// attentionAnswer rechecks the current choices before applying an operator's answer.
func (c *Controller) attentionAnswer(ctx context.Context, sc scope, p rpc.AttentionAnswerParams) (any, error) {
	if err := c.requireGrant(sc, "attention-answer", "attention answer"); err != nil {
		return nil, err
	}
	if len(p.Note) > 32<<10 {
		return nil, fmt.Errorf("%w: note is too long", domain.ErrInvalid)
	}
	cfg := c.config()
	items, err := c.attentionItems(ctx, cfg)
	if err != nil {
		return nil, err
	}
	index := slices.IndexFunc(items, func(it rpc.AttentionItem) bool { return it.Kind == p.Kind && it.ID == p.ID })
	if index < 0 {
		return nil, fmt.Errorf("%w: item is no longer waiting", domain.ErrConflict)
	}
	it := items[index]
	if !sc.sees(it.Project) {
		return nil, forbidden("attention item is outside the caller's projects")
	}
	actions := c.attentionActions(ctx, it)
	choice := slices.IndexFunc(actions, func(a attention.Action) bool { return a.Option.ID == p.Option })
	if choice < 0 {
		return nil, fmt.Errorf("%w: unknown option", domain.ErrInvalid)
	}
	a := actions[choice]
	if p.ExpectedTitle != "" && p.ExpectedTitle != a.Option.Title {
		return nil, fmt.Errorf("%w: choices changed, refresh before answering", domain.ErrConflict)
	}
	if !sc.admin {
		sc.actor = c.chatAnswerFrom(ctx, sc)
	}
	admin := scope{admin: true, actor: sc.actor}
	res, chatErr := c.ensureAttentionChat(ctx, cfg, it, "", false)
	if err := c.executeAttention(ctx, admin, a, p.Note); err != nil {
		return nil, err
	}
	if chatErr == nil && res.Session != "" && a.Verb != attention.VerbKeep {
		c.humanWrote(ctx, res.Session)
		c.resumeSession(ctx, res.Session)
		_, err = c.sessionSend(ctx, admin, rpc.SessionSendParams{ID: res.Session, Text: fmt.Sprintf("Chose option %d: %s\n%s", p.Option, a.Option.Title, p.Note)})
		if err != nil {
			c.log.WarnContext(ctx, "attention follow-up", "session", res.Session, "err", err)
		}
	}
	if t, err := c.store.Get(ctx, it.ID); err == nil && t.Kind != domain.KindSession {
		if _, err := store.AddComment(ctx, c.store, sc.actor, t.ID, fmt.Sprintf("Attention answer: %s. %s", a.Option.Title, p.Note)); err != nil {
			c.log.WarnContext(ctx, "record attention answer", "ticket", t.ID, "err", err)
		}
	}
	return res, nil
}

// Attention chats (#535, moved here from Desk by #606). Every attention
// item resolves in a chat: a ticket's escalation chat when it has one
// (#379), else a chat-pool session keyed attention:<kind>:<id>. When an
// item enters attention the controller starts that chat and lets its
// first turn run, so a click attaches to a session that already
// answered. The key is kept on tickets in meta.desk.attention_chat;
// other items use the default key. A chat ends when its item leaves
// attention.

// attentionChat is attention.chat: the item's chat, started when it has
// none. A pre-started chat is attached to and nothing is sent.
func (c *Controller) attentionChat(ctx context.Context, sc scope, p rpc.AttentionChatParams) (any, error) {
	if err := requireAdmin(sc, "attention chat"); err != nil {
		return nil, err
	}
	if p.Kind == "" || p.ID == "" || strings.ContainsAny(p.Kind+p.ID, " \n:") {
		return nil, fmt.Errorf("%w: kind and id are required", domain.ErrInvalid)
	}
	if sc.limited() {
		// The chat reads the item's ticket, so the item must be one the user sees.
		items, err := c.attentionItems(ctx, c.config())
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(items, func(it rpc.AttentionItem) bool {
			return it.Kind == p.Kind && it.ID == p.ID && sc.sees(it.Project)
		}) {
			return nil, forbidden("attention item %s %s is not waiting in %s's projects", p.Kind, p.ID, sc.actor)
		}
	}
	res, err := c.ensureAttentionChat(ctx, c.config(), rpc.AttentionItem{Kind: p.Kind, ID: p.ID, Title: p.Title}, p.Why, false)
	if err != nil {
		return nil, err
	}
	if !res.Started && res.Session != "" {
		// A click on a suspended chat resumes it now, so the session is
		// back by the time the operator types.
		c.resumeSession(ctx, res.Session)
	}
	return res, nil
}

// ensureAttentionChat finds or starts the item's chat. prestart marks a
// chat the controller starts on its own: it is suspended when idle and
// closed when the item leaves attention.
func (c *Controller) ensureAttentionChat(ctx context.Context, cfg *config.Config, it rpc.AttentionItem, why string, prestart bool) (rpc.AttentionChatResult, error) {
	route, err := conversation.RouteAttention(ctx, c.store, cfg.AttentionChatPool(), it, prestart)
	if err != nil || !route.Start {
		return route.Chat, err
	}
	res, t := route.Chat, route.Ticket
	sc := scope{admin: true, actor: "controller"}
	sess, started, err := c.keyedSession(ctx, cfg, sc, res.Pool, res.Key)
	if err != nil {
		return res, err
	}
	res.Session = sess.ID
	if !started {
		return res, nil
	}
	res.Started = true
	// Read-only until a human writes: the first turn reads the item and
	// proposes, it does not act (#606).
	c.super.setReadOnly(sess.ID, true)
	if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) {
		f.ReadOnly, f.Prestart = true, prestart
	}); err != nil {
		c.log.WarnContext(ctx, "attention chat fields", "session", sess.ID, "err", err)
	}
	// The prompt is context for the model: the first visible turn is its
	// own summary, as for escalation chats.
	if err := c.sendMessage(ctx, sess, "", c.attentionPrompt(ctx, it, why, t)); err != nil {
		return res, err
	}
	if t.ID != "" {
		if err := c.recordAttentionChat(ctx, t.ID, res.Key); err != nil {
			c.log.WarnContext(ctx, "record attention chat", "ticket", t.ID, "err", err)
		}
	}
	c.log.InfoContext(ctx, "attention chat opened", "item", it.Kind+":"+it.ID, "session", sess.ID, "prestart", prestart)
	return res, nil
}

// recordAttentionChat keeps key in meta.desk.attention_chat.
func (c *Controller) recordAttentionChat(ctx context.Context, id, key string) error {
	return c.updateDeskMeta(ctx, id, attention.MetaChat, key)
}

// recordAttentionSummary keeps a read-only attention chat's reply as the
// item's row summary, meta.desk.attention_summary (#607).
func (c *Controller) recordAttentionSummary(ctx context.Context, session, said string) {
	_, f, err := c.loadSession(ctx, session)
	if err != nil {
		return
	}
	id, s, ok := conversation.Summarize(f.Key, said)
	if !ok {
		return
	}
	if s.Recommend != "" {
		if err := c.updateDeskMeta(ctx, id, attention.MetaRecommend, s.Recommend); err != nil {
			c.log.WarnContext(ctx, "record attention recommendation", "ticket", id, "err", err)
		}
	}
	if err := c.updateDeskMeta(ctx, id, attention.MetaContext, s.Context); err != nil {
		c.log.WarnContext(ctx, "record attention context", "ticket", id, "err", err)
	}
	if err := c.updateDeskMeta(ctx, id, attention.MetaSummary, s.Row); err != nil {
		c.log.WarnContext(ctx, "record attention summary", "ticket", id, "err", err)
	}
}

// updateDeskMeta sets meta.desk.<field>, keeping the pack's other keys.
func (c *Controller) updateDeskMeta(ctx context.Context, id, field, value string) error {
	_, err := c.editMeta(ctx, "controller", id, func(t domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		if domain.MetaString(t.Meta, deskMetaPack, field) == value {
			return false, nil
		}
		d := domain.MetaMap(m[deskMetaPack])
		if d == nil {
			d = map[string]json.RawMessage{}
		}
		d[field], _ = json.Marshal(value)
		b, err := json.Marshal(d)
		m[deskMetaPack] = b
		return true, err
	})
	return err
}

// attentionPrompt is the context of a resolving chat's first turn.
func (c *Controller) attentionPrompt(ctx context.Context, it rpc.AttentionItem, why string, t domain.Ticket) string {
	p := conversation.AttentionPrompt{Item: it, Why: why, Ticket: t, Actions: c.attentionActions(ctx, it)}
	if it.Kind == rpc.AttentionRun && t.Kind == domain.KindRun {
		if run, err := c.runResult(ctx, t); err == nil {
			p.Run = &run
		}
	}
	return p.Text()
}

// sweepAttentionChats starts chats for items that entered attention, up
// to attention.prestart_max open at once, oldest item first, and closes
// attention chats whose item left (#606).
func (c *Controller) sweepAttentionChats(ctx context.Context, cfg *config.Config) {
	if c.draining.Load() {
		return
	}
	c.sweepQuestionFollows(ctx)
	// Without an attention chat pool the sweep still closes chats that
	// settled, such as escalation chats of closed tickets (JOB-238).
	pool := cfg.AttentionChatPool()
	// Only a chat that actually starts needs action choices for its prompt.
	src := &sweepSource{attentionSource: attentionSource{c: c, cfg: cfg}, tickets: map[string]domain.Ticket{}}
	items, err := attention.BuildRows(ctx, src)
	if err != nil {
		return
	}
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return
	}
	// Answered is not settled: a question's chat follows the asker (JOB-52).
	left, prestarted := conversation.Sweep(items, open,
		func(s domain.Ticket, f domain.SessionFields) bool { return c.questionChatOpen(ctx, s, f) },
		func(id string) bool { return c.escalationSettled(ctx, id) })
	closed := map[string]bool{}
	for _, l := range left {
		c.closeAttentionChat(ctx, cfg, l.Session, l.Item)
		closed[l.Session.ID] = true
	}
	if pool == "" || !cfg.PrestartOn() {
		return
	}
	limit := cfg.Attention.PrestartLimit()
	p := cfg.Pools[pool]
	hasEscalation := func(t domain.Ticket) bool {
		_, _, _, ok := c.escalationChat(ctx, cfg, t)
		return ok
	}
	// One read of the open sessions answers every item below: which keys
	// already have a chat, and how many slots the chat pool uses. A chat
	// started in the loop adds a slot. Without this each item cost a pool
	// list, a ticket Get and a keyed lookup every tick (#1514).
	keys := map[string]bool{}
	var inPool []domain.Ticket
	for _, s := range open {
		if closed[s.ID] {
			continue
		}
		if f, err := domain.DecodeFields[domain.SessionFields](s); err == nil && f.Key != "" {
			keys[f.Key] = true
		}
		if s.Pool == pool {
			inPool = append(inPool, s)
		}
	}
	slots := countedSessions(inPool)
	chats := src.chatSource()
	for _, it := range items {
		if prestarted >= limit {
			return
		}
		if keys[src.chatKey(it)] {
			continue
		}
		// Pre-started chats take pool slots, never the human one.
		if p.MaxSessions > 0 && slots >= p.MaxSessions {
			return
		}
		if !conversation.Prestartable(ctx, chats, it, hasEscalation) {
			continue
		}
		res, err := c.ensureAttentionChat(ctx, cfg, it, "", true)
		if err != nil {
			c.log.WarnContext(ctx, "prestart attention chat", "item", it.Kind+":"+it.ID, "err", err)
			continue
		}
		if res.Started {
			prestarted++
			slots++
		}
	}
}

// sweepSource is attentionSource that remembers the tickets it listed, so
// the sweep reads each item's ticket from the list instead of one Get per
// item.
type sweepSource struct {
	attentionSource
	tickets map[string]domain.Ticket
}

func (s *sweepSource) note(ts ...domain.Ticket) {
	for _, t := range ts {
		s.tickets[t.ID] = t
	}
}

func (s *sweepSource) LabeledOpen(ctx context.Context, label string) ([]domain.Ticket, error) {
	ts, err := s.attentionSource.LabeledOpen(ctx, label)
	s.note(ts...)
	return ts, err
}

func (s *sweepSource) NeedsHumanRuns(ctx context.Context) ([]domain.Ticket, error) {
	ts, err := s.attentionSource.NeedsHumanRuns(ctx)
	s.note(ts...)
	return ts, err
}

func (s *sweepSource) TimedOut(ctx context.Context) ([]attention.Waiting, error) {
	ws, err := s.attentionSource.TimedOut(ctx)
	for _, w := range ws {
		s.note(w.Ticket)
	}
	return ws, err
}

// chatKey is the key of the chat that resolves it: the default key, or the
// one recorded on its ticket (a threaded question).
func (s *sweepSource) chatKey(it rpc.AttentionItem) string {
	if t, ok := s.tickets[it.ID]; ok && slices.Contains(attention.TicketKinds, it.Kind) {
		if k := domain.MetaString(t.Meta, domain.MetaDesk, attention.MetaChat); k != "" {
			return k
		}
	}
	return attention.Key(it.Kind, it.ID)
}

// chatSource reads tickets the sweep already listed from memory.
func (s *sweepSource) chatSource() conversation.ChatSource {
	return listedTickets{ChatSource: s.c.store, tickets: s.tickets}
}

type listedTickets struct {
	conversation.ChatSource
	tickets map[string]domain.Ticket
}

func (l listedTickets) Get(ctx context.Context, id string) (domain.Ticket, error) {
	if t, ok := l.tickets[id]; ok {
		return t, nil
	}
	return l.ChatSource.Get(ctx, id)
}

// closeAttentionChat ends the chat of an item that left attention.
func (c *Controller) closeAttentionChat(ctx context.Context, cfg *config.Config, s domain.Ticket, item string) {
	c.log.InfoContext(ctx, "attention item left, closing its chat", "item", item, "session", s.ID)
	_, err := c.closeTicketIn(ctx, cfg, scope{admin: true, actor: "controller"}, rpc.CloseParams{ID: s.ID, Resolution: "resolved"})
	if err != nil && !errors.Is(err, domain.ErrClosed) {
		c.log.WarnContext(ctx, "close attention chat", "session", s.ID, "err", err)
	}
}

// checkReadOnly refuses a write from a read-only session. Which methods
// count as reads is conversation.ReadOnlyMethods.
func (c *Controller) checkReadOnly(sc scope, method string) error {
	if sc.admin || sc.session == "" || !c.super.isReadOnly(sc.session) || conversation.ReadOnlyMethod(method) {
		return nil
	}
	return forbidden("session %s is read-only until the operator sends a message (%s)", sc.session, method)
}

// humanWrote lifts a session's read-only state: a human sent it a message.
func (c *Controller) humanWrote(ctx context.Context, id string) {
	if !c.super.isReadOnly(id) {
		return
	}
	c.super.setReadOnly(id, false)
	if err := c.updateSessionFields(ctx, id, func(f *domain.SessionFields) { f.ReadOnly = false }); err != nil {
		c.log.WarnContext(ctx, "clear read-only", "session", id, "err", err)
	}
}

// resumeSession wakes a suspended session so its host is back before the
// next message.
func (c *Controller) resumeSession(ctx context.Context, id string) {
	if _, f, err := c.loadSession(ctx, id); err != nil || !f.Suspended {
		return
	}
	if err := c.updateSessionFields(ctx, id, func(f *domain.SessionFields) { f.Suspended = false }); err != nil {
		c.log.WarnContext(ctx, "resume session", "session", id, "err", err)
	}
	c.super.wakeRunner(id)
}

// Decisions (#603). A planner proposal is a ticket labeled proposed whose
// meta.github names the proposal issue. decision.resolve acts on the issue,
// not only on the ticket: approve relabels it proposed -> target, reject
// closes it as not planned, dismiss leaves it. Each closes the ticket and
// clears the deferral of tickets waiting on the proposal, so the planner
// resumes now instead of after its release --until.

// Both decision grants are project-scoped and require an explicit target.
func (c *Controller) projectTicket(ctx context.Context, sc scope, id string) (domain.Ticket, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return domain.Ticket{}, err
	}
	if !sc.sees(t.Project) {
		return domain.Ticket{}, forbidden("%s is in another project", id)
	}
	return t, nil
}

// decisionResolve applies tracker changes before closing the proposal and waking waiters.
func (c *Controller) decisionResolve(ctx context.Context, sc scope, p rpc.DecisionResolveParams) (any, error) {
	if err := c.requireGrant(sc, grantDecisionResolve, "decision resolve"); err != nil {
		return nil, err
	}
	t, err := c.projectTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	plan, err := attention.PlanDecision(t, p, sc.actor, github.RefNumber)
	if err != nil {
		return nil, err
	}
	if key := plan.Ref.Linear; key != "" {
		switch p.Action {
		case rpc.DecisionApprove:
			err = c.approveLinear(ctx, key, plan.IssueComment)
		case rpc.DecisionReject:
			err = c.rejectLinear(ctx, key, plan.IssueComment)
		}
		if err != nil {
			return nil, err
		}
	} else if !plan.Ref.External.IsZero() {
		switch p.Action {
		case rpc.DecisionApprove:
			intakeState := ""
			if plan.Ref.External.Provider == config.TrackerAzDO {
				intakeState = attention.AzDOIntakeState(c.config(), plan.Ref.External.Scope)
			}
			err = c.approveIssue(ctx, plan.Ref.External, intakeState, plan.IssueComment)
		case rpc.DecisionReject:
			err = c.rejectIssue(ctx, plan.Ref.External, plan.IssueComment)
		}
		if err != nil {
			return nil, err
		}
	}
	for _, change := range plan.GitHubChanges() {
		if err := c.githubWrite(ctx, plan.Ref.Repo, change); err != nil && (!change.AllowMissing || !github.IsNotFound(err)) {
			return nil, err
		}
	}
	if _, err := store.AddComment(ctx, c.store, sc.actor, t.ID, plan.TicketComment(c.linearIntakeState)); err != nil {
		return nil, err
	}
	// The ticket may be held (the planner parked it while holding, or a
	// session works it): close it as admin, its holder loses the claim.
	closed, err := store.Close(ctx, c.store, sc.actor, t.ID, nil, plan.Resolution)
	if err != nil {
		return nil, err
	}
	c.countClose(ctx, closed)
	var undeferred []string
	if plan.HasIssue {
		undeferred = c.undeferWaiting(ctx, t, plan, sc.actor)
	}
	c.waits.All()
	return rpc.DecisionResolveResult{Ticket: closed, Undeferred: undeferred}, nil
}

// undeferWaiting clears defer_until on open tickets waiting on the
// proposal: in the decision's project, with the same meta.github issue,
// or naming the issue (owner/repo#n or #n) in their title or body.
func (c *Controller) undeferWaiting(ctx context.Context, d domain.Ticket, plan attention.Decision, who string) []string {
	ts, err := c.store.List(ctx, store.Filter{Project: d.Project, Status: domain.StatusOpen, Limit: math.MaxInt32})
	if err != nil {
		c.log.WarnContext(ctx, "decision: list waiting", "ticket", d.ID, "err", err)
		return nil
	}
	now := c.now()
	var out []string
	for _, t := range ts {
		if !plan.Waiting(t, now) {
			continue
		}
		if _, err := c.clearDefer(ctx, t, who, "decision "+d.ID+" resolved"); err != nil {
			c.log.WarnContext(ctx, "decision: undefer", "ticket", t.ID, "err", err)
			continue
		}
		out = append(out, t.ID)
	}
	return out
}

// clearDefer sets defer_until to zero and notes who did it.
func (c *Controller) clearDefer(ctx context.Context, t domain.Ticket, who, why string) (domain.Ticket, error) {
	zero := time.Time{}
	u, err := c.store.Update(ctx, who, t.ID, store.Update{DeferUntil: &zero})
	if err != nil {
		return u, err
	}
	if _, err := store.AddComment(ctx, c.store, who, t.ID, "Deferral cleared: "+why); err != nil {
		c.log.WarnContext(ctx, "undefer comment", "ticket", t.ID, "err", err)
	}
	return u, nil
}

// ticketUndefer clears a ticket's deferral. Sessions need the
// ticket-undefer grant and stay in their own project (#603).
func (c *Controller) ticketUndefer(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if err := c.requireGrant(sc, grantTicketUndefer, "ticket undefer"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: ticket id is required", domain.ErrInvalid)
	}
	t, err := c.projectTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if t.DeferUntil.IsZero() {
		return t, nil
	}
	return c.clearDefer(ctx, t, sc.actor, "by "+sc.actor)
}
