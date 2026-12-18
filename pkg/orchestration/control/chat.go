package control

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// sessionSend delivers text to a session as a message ticket, so queueing
// and interrupts are the #16 delivery. By pool and key it starts the
// session when a chat pool has none open for the key.
func (c *Controller) sessionSend(ctx context.Context, sc scope, p rpc.SessionSendParams) (any, error) {
	if err := requireAdmin(sc, "session send"); err != nil {
		return nil, err
	}
	probe, err := conversation.CheckSend(p)
	if err != nil {
		return nil, err
	}
	var sess domain.Ticket
	var origin *domain.MessageOrigin
	if p.Origin != nil {
		cp := *p.Origin
		origin = &cp
	}
	pool := p.Pool
	switch {
	case p.ID != "":
		if sess, err = c.openSessionTicket(ctx, p.ID); err != nil {
			return nil, err
		}
		if !sc.sees(sess.Project) {
			return nil, sc.notIn(sess.Project)
		}
		pool = sess.Pool
		if origin != nil {
			if b, berr := conversation.GetBinding(ctx, c.store, origin.Gateway, origin.Channel); berr == nil && b.Session == sess.ID && !b.AllowsInbound() {
				return nil, fmt.Errorf("%w: binding %s is outbound-only and does not accept inbound messages", domain.ErrInvalid, b.Key())
			}
		}
	case p.Gateway != "" && p.Channel != "":
		b, berr := conversation.GetBinding(ctx, c.store, p.Gateway, p.Channel)
		if berr != nil {
			return nil, berr
		}
		if !b.AllowsInbound() {
			return nil, fmt.Errorf("%w: binding %s is outbound-only and does not accept inbound messages", domain.ErrInvalid, b.Key())
		}
		if sess, err = c.openSessionTicket(ctx, b.Session); err != nil {
			return nil, err
		}
		if !sc.sees(sess.Project) {
			return nil, sc.notIn(sess.Project)
		}
		pool = sess.Pool
		if origin == nil {
			origin = &domain.MessageOrigin{Gateway: b.Gateway, Channel: b.Channel}
		} else {
			if origin.Gateway == "" {
				origin.Gateway = b.Gateway
			}
			if origin.Channel == "" {
				origin.Channel = b.Channel
			}
		}
	default:
		if b, ok, berr := conversation.GetBindingByKey(ctx, c.store, p.Key); berr == nil && ok {
			if !b.AllowsInbound() {
				return nil, fmt.Errorf("%w: binding %s is outbound-only and does not accept inbound messages", domain.ErrInvalid, b.Key())
			}
			if sess, err = c.openSessionTicket(ctx, b.Session); err != nil {
				return nil, err
			}
			if !sc.sees(sess.Project) {
				return nil, sc.notIn(sess.Project)
			}
			pool = sess.Pool
			if origin == nil {
				origin = &domain.MessageOrigin{Gateway: b.Gateway, Channel: b.Channel}
			}
		} else if err := c.checkPool(sc, pool); err != nil {
			return nil, err
		}
	}
	// Check before keyedSession, so a refused send starts no session.
	if p.Interrupt {
		if err := c.checkInterrupt(ctx, "pool:"+pool); err != nil {
			return nil, err
		}
	}
	if p.Attach {
		if pl, ok := c.config().Pools[pool]; !ok || pl.Attach != config.AttachRW {
			return nil, fmt.Errorf("%w: pool %q of session %s does not allow rw attach (set attach: rw)", domain.ErrInvalid, pool, sess.ID)
		}
	}
	var started bool
	if sess.ID == "" {
		if sess, started, err = c.keyedSession(ctx, c.config(), sc, pool, p.Key); err != nil {
			return nil, err
		}
	}
	if probe {
		return rpc.SessionSendResult{Session: sess.ID}, nil
	}
	sessFields, _ := domain.DecodeFields[domain.SessionFields](sess)
	passive := !conversation.ShouldTrigger(sessFields.ReplyMode, pool, p.Text, p.NoReply, p.Reply)
	if !passive {
		// A human writing lifts the read-only first turn (#606).
		c.humanWrote(ctx, sess.ID)
		c.noteOperator(ctx, sess, sc.actor)
		c.resumeSession(ctx, sess.ID)
	}
	id, err := c.store.NewID(sess.Project)
	if err != nil {
		return nil, err
	}
	attachments, err := c.saveAttachments(sc, sess.ID, id, p.Attachments)
	if err != nil {
		return nil, err
	}
	m, err := c.queueMessage(ctx, sess, id, p.Text, domain.MessageFields{
		From: sc.actor, Interrupt: p.Interrupt && !passive, Context: p.Context, Attachments: attachments, Passive: passive, Origin: origin,
	})
	if err != nil {
		if len(attachments) > 0 {
			conversation.RemoveAttachments(c.attachmentDir(sess.ID), id)
		}
		return nil, err
	}
	return rpc.SessionSendResult{Session: sess.ID, Message: m, Started: started}, nil
}

// Controller prompts must not lift read-only or change the chat's operator.
func (c *Controller) sendMessage(ctx context.Context, sess domain.Ticket, text, msgContext string) error {
	_, err := c.queueMessage(ctx, sess, "", text, domain.MessageFields{From: "controller", Context: msgContext})
	return err
}

func (c *Controller) queueMessage(ctx context.Context, sess domain.Ticket, id, text string, f domain.MessageFields) (domain.Ticket, error) {
	draft, err := conversation.Message(sess, id, text, f)
	if err != nil {
		return domain.Ticket{}, err
	}
	m, err := store.Create(ctx, c.store, f.From, draft)
	if err == nil && !f.Passive {
		c.super.wakeRunner(sess.ID)
	}
	return m, err
}

// openSessionTicket rejects closed sessions and tickets of other kinds.
func (c *Controller) openSessionTicket(ctx context.Context, id string) (domain.Ticket, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return t, err
	}
	if t.Kind != domain.KindSession {
		return t, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, id, t.Kind)
	}
	if t.Status == domain.StatusClosed {
		return t, fmt.Errorf("%w: session %s", domain.ErrClosed, id)
	}
	return t, nil
}

// keyedSession finds the open session for key in pool, or starts one when
// pool is a chat pool. Ticket pools get sessions from the supervisor only.
func (c *Controller) keyedSession(ctx context.Context, cfg *config.Config, sc scope, pool, key string) (domain.Ticket, bool, error) {
	if sess, start, err := conversation.RouteKeyed(ctx, c.store, cfg, pool, key); err != nil || !start {
		return sess, false, err
	}
	if err := c.humanSlot(ctx, cfg, pool); err != nil {
		return domain.Ticket{}, false, err
	}
	p := cfg.Pools[pool]
	t, err := c.newSession(ctx, cfg, sc.actor, p.Project, pool, p.Agent, key, pool+" "+key, "", "")
	if errors.Is(err, domain.ErrAlreadyExist) {
		// A concurrent send created it; the key index allows one open.
		if t, ok, ferr := conversation.OpenKeyed(ctx, c.store, key); ferr == nil && ok && t.Pool == pool {
			return t, false, nil
		}
	}
	if err != nil {
		return domain.Ticket{}, false, err
	}
	return t, true, nil
}

// humanSlot checks that a human-initiated session (a chat send by key, a
// manual session.new in a pool) may start in pool. The supervisor fills a
// pool up to max_sessions; humans get one slot over that, so queued work
// never blocks a human from reaching a session (#190). Pools with
// max_sessions 0 are manual-only and stay uncapped.
func (c *Controller) humanSlot(ctx context.Context, cfg *config.Config, pool string) error {
	p, ok := cfg.Pools[pool]
	if !ok || p.MaxSessions == 0 {
		return nil
	}
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
	if err != nil {
		return err
	}
	// A suspended session has no host and takes no slot (JOB-189).
	if n := countedSessions(open); n >= p.MaxSessions+1 {
		return fmt.Errorf("%w: pool %s has %d open sessions, max_sessions %d plus one reserved human slot", domain.ErrConflict, pool, n, p.MaxSessions)
	}
	return nil
}

// attachmentDir keeps files outside agent-writable session mounts; they
// are reaped with the session.
func (c *Controller) attachmentDir(session string) string {
	return conversation.AttachmentDir(c.root.Dir, session)
}

// saveAttachments writes files for a message of session, masking secrets
// in text documents first.
func (c *Controller) saveAttachments(sc scope, session, message string, files []rpc.AttachmentContent) ([]domain.MessageAttachment, error) {
	return conversation.SaveAttachments(c.attachmentDir(session), message, files, func(text *string) {
		c.redactWrite(sc, "chat attachment", message, text)
	})
}

// chatManage holds the name lock through planning and execution. Archive
// and resolve close the session, resolve first closes the escalation
// ticket the chat answered for, and neither touches the journal, so the
// transcript stays for restore.
func (c *Controller) chatManage(ctx context.Context, sc scope, p rpc.ChatManageParams) (any, error) {
	if err := requireAdmin(sc, "chat manage"); err != nil {
		return nil, err
	}
	c.chatMu.Lock()
	defer c.chatMu.Unlock()
	cfg := c.config()
	plan, err := conversation.PlanChat(ctx, c.store, cfg, p)
	if err != nil {
		return nil, err
	}
	t, name := plan.Session, plan.Name
	if p.Action == conversation.ActionThread {
		if !sc.sees(plan.Parent.Project) {
			return nil, sc.notIn(plan.Parent.Project)
		}
		if p.Pool == "" {
			p.Pool = plan.Parent.Pool
		}
	}
	if err := c.checkPool(sc, p.Pool); err != nil {
		return nil, err
	}
	if t.ID != "" && !sc.sees(t.Project) {
		return nil, sc.notIn(t.Project)
	}
	targetIsRoom := false
	if t.ID != "" {
		if tf, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
			targetIsRoom = tf.Room
		}
	}
	if isRoomConfigAction(p.Action, targetIsRoom) {
		if err := requireFullAdmin(sc, "room configuration ("+p.Action+")"); err != nil {
			return nil, err
		}
	}
	switch p.Action {
	case conversation.ActionNew:
		sess, _, err := c.keyedSession(ctx, cfg, sc, p.Pool, conversation.DeskPrefix+strings.ToLower(rand.Text()[:12]))
		if err != nil {
			return nil, err
		}
		if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) { f.Named = true; f.DisplayName = name }); err != nil {
			return nil, err
		}
		if _, err := c.sessionSend(ctx, sc, rpc.SessionSendParams{ID: sess.ID, Text: p.Text, Context: p.Context, Attachments: p.Attachments}); err != nil {
			return nil, err
		}
		return c.sessionInfo(ctx, sess.ID)
	case conversation.ActionRoom:
		poolCfg, ok := cfg.Pools[p.Pool]
		if !ok || !poolCfg.Chat() {
			return nil, fmt.Errorf("%w: pool %q is not a chat pool", domain.ErrInvalid, p.Pool)
		}
		key := strings.TrimSpace(p.Key)
		if key == "" {
			key = conversation.RoomPrefix + roomSlug(name) + "-" + strings.ToLower(rand.Text()[:6])
		} else if strings.ContainsAny(key, " \t\r\n") {
			return nil, fmt.Errorf("%w: room key must not contain whitespace", domain.ErrInvalid)
		}
		hasInitial := strings.TrimSpace(p.Text) != "" || len(p.Attachments) > 0
		var sess domain.Ticket
		if hasInitial {
			sess, _, err = c.keyedSession(ctx, cfg, sc, p.Pool, key)
			if err != nil {
				return nil, err
			}
			if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) {
				f.Room, f.Named, f.DisplayName, f.ReplyMode, f.Prompt = true, true, name, plan.ReplyMode, plan.Prompt
			}); err != nil {
				return nil, err
			}
			if _, err := c.sessionSend(ctx, sc, rpc.SessionSendParams{ID: sess.ID, Text: p.Text, Context: p.Context, Attachments: p.Attachments}); err != nil {
				return nil, err
			}
		} else {
			sess, err = c.newSuspendedRoom(ctx, cfg, sc.actor, poolCfg.Project, p.Pool, poolCfg.Agent, key, name, plan.ReplyMode, plan.Prompt)
			if err != nil {
				return nil, err
			}
		}
		for _, bp := range p.Bindings {
			rb := domain.RoomBinding{
				Gateway:     strings.TrimSpace(bp.Gateway),
				Channel:     strings.TrimSpace(bp.Channel),
				Session:     sess.ID,
				Label:       strings.TrimSpace(bp.Label),
				Direction:   strings.TrimSpace(bp.Direction),
				RelayHumans: bp.RelayHumans,
				Source:      domain.BindingSourceDynamic,
				Meta:        bp.Meta,
				CreatedBy:   sc.actor,
			}
			if _, err := conversation.UpsertBinding(ctx, c.store, rb, c.now(), false); err != nil {
				return nil, err
			}
		}
		if len(p.Bindings) > 0 {
			c.publishGatewayChange(sess.ID)
		}
		return c.sessionInfo(ctx, sess.ID)
	case conversation.ActionThread:
		key := fmt.Sprintf("%s%s:%d:%s", conversation.ThreadPrefix, plan.Parent.ID, p.RootSeq, strings.ToLower(rand.Text()[:8]))
		sess, _, err := c.keyedSession(ctx, cfg, sc, p.Pool, key)
		if err != nil {
			return nil, err
		}
		if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) {
			f.DisplayName = name
			f.ParentSession = plan.Parent.ID
			f.RootSeq = p.RootSeq
			f.RootMessage = p.RootMessage
		}); err != nil {
			return nil, err
		}
		seed := c.threadSeedContext(ctx, plan.Parent, p.RootSeq, p.RootMessage)
		combinedCtx := strings.TrimSpace(strings.Join(nonEmpty(seed, p.Context), "\n\n"))
		if _, err := c.sessionSend(ctx, sc, rpc.SessionSendParams{
			ID: sess.ID, Text: p.Text, Context: combinedCtx, Attachments: p.Attachments, Reply: true,
		}); err != nil {
			return nil, err
		}
		for _, bp := range p.Bindings {
			rb := domain.RoomBinding{
				Gateway:     strings.TrimSpace(bp.Gateway),
				Channel:     strings.TrimSpace(bp.Channel),
				Session:     sess.ID,
				Label:       strings.TrimSpace(bp.Label),
				Direction:   strings.TrimSpace(bp.Direction),
				RelayHumans: bp.RelayHumans,
				Source:      domain.BindingSourceDynamic,
				Meta:        bp.Meta,
				CreatedBy:   sc.actor,
			}
			if _, err := conversation.UpsertBinding(ctx, c.store, rb, c.now(), false); err != nil {
				return nil, err
			}
		}
		if len(p.Bindings) > 0 {
			c.publishGatewayChange(sess.ID)
		}
		return c.sessionInfo(ctx, sess.ID)
	case conversation.ActionBind:
		rb := domain.RoomBinding{
			Gateway:     strings.TrimSpace(p.Binding.Gateway),
			Channel:     strings.TrimSpace(p.Binding.Channel),
			Session:     t.ID,
			Label:       strings.TrimSpace(p.Binding.Label),
			Direction:   strings.TrimSpace(p.Binding.Direction),
			RelayHumans: p.Binding.RelayHumans,
			Source:      domain.BindingSourceDynamic,
			Meta:        p.Binding.Meta,
			CreatedBy:   sc.actor,
		}
		saved, err := conversation.UpsertBinding(ctx, c.store, rb, c.now(), false)
		if err != nil {
			return nil, err
		}
		_ = c.store.Record(ctx, sc.actor, t.ID, "room_bind", saved)
		c.publishGatewayChange(t.ID)
	case conversation.ActionUnbind:
		removed, err := conversation.DeleteBinding(ctx, c.store, strings.TrimSpace(p.Binding.Gateway), strings.TrimSpace(p.Binding.Channel), t.ID)
		if err != nil {
			return nil, err
		}
		if removed {
			_ = c.store.Record(ctx, sc.actor, t.ID, "room_unbind", map[string]string{"gateway": p.Binding.Gateway, "channel": p.Binding.Channel})
			c.publishGatewayChange(t.ID)
		}
	case conversation.ActionMode:
		if err := c.updateSessionFields(ctx, t.ID, func(f *domain.SessionFields) { f.ReplyMode = plan.ReplyMode }); err != nil {
			return nil, err
		}
	case conversation.ActionPrompt:
		if err := c.updateSessionFields(ctx, t.ID, func(f *domain.SessionFields) { f.Prompt = plan.Prompt }); err != nil {
			return nil, err
		}
	case conversation.ActionConvert:
		// The stable routing key keeps pending messages and source references valid.
		if err := c.updateSessionFields(ctx, t.ID, func(f *domain.SessionFields) { conversation.Convert(f, name) }); err != nil {
			return nil, err
		}
	case conversation.ActionRename:
		if err := c.setDisplayName(ctx, sc.actor, t.ID, name); err != nil {
			return nil, err
		}
	case conversation.ActionArchive, conversation.ActionResolve:
		if plan.ResolveID != "" {
			if _, err := c.closeTicketIn(ctx, cfg, sc, rpc.CloseParams{ID: plan.ResolveID, Resolution: "done", Comment: conversation.ResolveComment}); err != nil && !errors.Is(err, domain.ErrClosed) {
				return nil, err
			}
		}
		if t.Status != domain.StatusClosed {
			if _, err := c.sessionCloseRPC(ctx, sc, rpc.SessionCloseParams{ID: t.ID, Reason: "chat archived"}); err != nil {
				return nil, err
			}
		}
		at := c.now()
		if err := c.updateSessionFields(ctx, t.ID, func(f *domain.SessionFields) { f.Archived = &at }); err != nil {
			return nil, err
		}
		if n, _ := conversation.DeleteSessionBindings(ctx, c.store, t.ID); n > 0 {
			c.publishGatewayChange(t.ID)
		}
	case conversation.ActionRestore:
		if plan.Reopen == nil {
			return c.sessionInfo(ctx, t.ID)
		}
		if err := c.humanSlot(ctx, cfg, t.Pool); err != nil {
			return nil, err
		}
		reopened, err := c.store.Update(ctx, sc.actor, t.ID, *plan.Reopen)
		if err != nil {
			return nil, err
		}
		if err := c.openSession(reopened); err != nil {
			return nil, err
		}
		c.drive(cfg, reopened)
	}
	return c.sessionInfo(ctx, t.ID)
}

// deskCommand is view-only and can target only the caller's own chat.
func (c *Controller) deskCommand(ctx context.Context, sc scope, p rpc.DeskCommandParams) (any, error) {
	if err := c.requireGrant(sc, "desk-command", "desk command"); err != nil {
		return nil, err
	}
	if p.Session == "" {
		p.Session = sc.session
	}
	if !sc.admin && p.Session != sc.session {
		return nil, forbidden("desk command must target this session")
	}
	t, err := c.openSessionTicket(ctx, p.Session)
	if err != nil {
		return nil, err
	}
	if !sc.sees(t.Project) {
		return nil, sc.notIn(t.Project)
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil {
		return nil, fmt.Errorf("%w: desk commands require a named chat", domain.ErrInvalid)
	}
	if err := conversation.CheckViewTarget(f); err != nil {
		return nil, err
	}
	if err := conversation.CheckView(p); err != nil {
		return nil, err
	}
	ev := rpc.Event{Kind: "desk", Op: p.Action, Session: t.ID, Args: p.Args, Time: c.now(), Actor: sc.actor}
	if err := c.store.Record(ctx, sc.actor, t.ID, "desk_command", p); err != nil {
		return nil, err
	}
	if c.events != nil {
		c.events.Publish([]rpc.Event{ev})
	}
	return ev, nil
}

// checkInterrupt refuses an interrupt message to a pool whose interrupt
// setting is refuse (JOB-206). to is a MessageFields.To: pool:<name>, a
// session id or a session key. A recipient that resolves to no session is
// not refused here: the message waits like any other.
func (c *Controller) checkInterrupt(ctx context.Context, to string) error {
	pool, ok := strings.CutPrefix(to, "pool:")
	if !ok {
		pool = c.recipientPool(ctx, to)
	}
	if p, ok := c.config().Pools[pool]; ok && p.RefusesInterrupt() {
		return forbidden("pool %s does not accept interrupt messages (interrupt: %s); send without interrupt", pool, config.InterruptRefuse)
	}
	return nil
}

// resolveOpenSession looks up an open session addressed by id, exact key, or
// "room:<display-name>" (case-insensitive match on unique open room names).
// byName is true when matched by room display name rather than id or exact key.
func (c *Controller) resolveOpenSession(ctx context.Context, to string) (t domain.Ticket, f domain.SessionFields, byName, ok bool) {
	if to == "" || strings.HasPrefix(to, "pool:") {
		return domain.Ticket{}, domain.SessionFields{}, false, false
	}
	if sess, err := c.store.Get(ctx, to); err == nil && sess.Kind == domain.KindSession && sess.Status != domain.StatusClosed {
		sf, _ := domain.DecodeFields[domain.SessionFields](sess)
		return sess, sf, false, true
	}
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Limit: store.NoLimit})
	if err != nil {
		return domain.Ticket{}, domain.SessionFields{}, false, false
	}
	for _, sess := range open {
		if sf, err := domain.DecodeFields[domain.SessionFields](sess); err == nil && sf.Key == to {
			return sess, sf, false, true
		}
	}
	if roomName, isRoom := strings.CutPrefix(to, conversation.RoomPrefix); isRoom && roomName != "" {
		for _, sess := range open {
			if sf, err := domain.DecodeFields[domain.SessionFields](sess); err == nil && sf.Room && strings.EqualFold(sf.DisplayName, roomName) {
				return sess, sf, true, true
			}
		}
	}
	if b, ok, err := conversation.GetBindingByKey(ctx, c.store, to); err == nil && ok {
		if sess, err := c.store.Get(ctx, b.Session); err == nil && sess.Kind == domain.KindSession && sess.Status != domain.StatusClosed {
			sf, _ := domain.DecodeFields[domain.SessionFields](sess)
			return sess, sf, false, true
		}
	}
	return domain.Ticket{}, domain.SessionFields{}, false, false
}

// recipientPool is the pool of the open session to names by id or key, or
// "" when none does.
func (c *Controller) recipientPool(ctx context.Context, to string) string {
	if sess, _, _, ok := c.resolveOpenSession(ctx, to); ok {
		return sess.Pool
	}
	return ""
}

// Question chats (JOB-52) work like escalation chats: the operator talks
// to the chat agent, which answers the asking worker with question.answer
// (grant question-answer), then reports the worker's reaction in the
// chat. A re-ask from the same session on the same ticket threads into
// the open chat. The chat stays open while a follow-up or re-ask is
// unsettled or a Desk client watches it.

// grantQuestionAnswer lets a chat relay an operator's answer in its project.
const grantQuestionAnswer = "question-answer"

// noteOperator keeps the human who wrote to an attention chat, so the
// answer the chat relays records them as from.
func (c *Controller) noteOperator(ctx context.Context, sess domain.Ticket, actor string) {
	if !conversation.NewOperator(sess, actor) {
		return
	}
	if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) { f.Operator = actor }); err != nil {
		c.log.WarnContext(ctx, "record chat operator", "session", sess.ID, "err", err)
	}
}

// chatAnswerFrom is who a session's answer is from: the operator who
// wrote to the chat, else the session.
func (c *Controller) chatAnswerFrom(ctx context.Context, sc scope) string {
	if _, f, err := c.loadSession(ctx, sc.session); err == nil && f.Operator != "" {
		return f.Operator
	}
	return sc.actor
}

// followAnswer marks the answering chat as waiting on the asker's
// reaction to message (nil when the asker had ended).
func (c *Controller) followAnswer(ctx context.Context, chat string, qt domain.Ticket, qm questionMeta, msg *domain.Ticket) {
	if chat == "" {
		return
	}
	fl := &domain.QuestionFollow{Question: qt.ID, Ticket: qm.Ticket, Asker: qm.Session, Since: c.now().UTC()}
	if msg != nil {
		fl.Message = msg.ID
	}
	if err := c.updateSessionFields(ctx, chat, func(f *domain.SessionFields) { f.Follow = fl }); err != nil {
		c.log.WarnContext(ctx, "follow answer", "session", chat, "err", err)
	}
}

// answerDelivered is called after the turn that delivered msgs ended: a
// chat following one of them reports the reaction now.
func (c *Controller) answerDelivered(ctx context.Context, msgs []domain.Ticket) {
	for i := range msgs {
		if err := c.reportReactions(ctx, &msgs[i]); err != nil {
			return
		}
	}
}

// reportReactions ends the matching follow-ups on open chats.
func (c *Controller) reportReactions(ctx context.Context, delivered *domain.Ticket) error {
	ready, err := conversation.ReadyFollows(ctx, c.store, delivered)
	if err != nil {
		return err
	}
	for _, r := range ready {
		c.reportReaction(ctx, r.Chat, r.Follow)
	}
	return nil
}

// sweepQuestionFollows reports reactions whose delivery turn will never
// end here: the asker ended, or the answer had no session to go to.
func (c *Controller) sweepQuestionFollows(ctx context.Context) {
	_ = c.reportReactions(ctx, nil)
}

// reportReaction tells the chat what the asker did after the answer and
// ends the follow-up.
func (c *Controller) reportReaction(ctx context.Context, chat domain.Ticket, fl domain.QuestionFollow) {
	if err := c.updateSessionFields(ctx, chat.ID, func(f *domain.SessionFields) { f.Follow = nil }); err != nil {
		c.log.WarnContext(ctx, "end follow-up", "session", chat.ID, "err", err)
		return
	}
	text := conversation.QuestionReaction(ctx, c.store, fl, c.now, func(t domain.Ticket) (string, string) {
		rm, ok := reportOf(t)
		if !ok {
			return "", ""
		}
		return rm.State, rm.Note
	})
	if err := c.sendMessage(ctx, chat, "", text); err != nil {
		c.log.WarnContext(ctx, "report reaction", "session", chat.ID, "err", err)
	}
	c.log.InfoContext(ctx, "question reaction", "question", fl.Question, "session", chat.ID)
}

// A re-ask is linked before it is announced. An active follow-up announces it later.
func (c *Controller) threadQuestion(ctx context.Context, q domain.Ticket, qm questionMeta) {
	chat, key, prompt := conversation.QuestionThread(ctx, c.store, q, qm)
	if key == "" {
		return
	}
	if err := c.recordAttentionChat(ctx, q.ID, key); err != nil {
		c.log.WarnContext(ctx, "thread question", "question", q.ID, "err", err)
		return
	}
	if prompt != "" {
		if err := c.sendMessage(ctx, chat, "", prompt); err != nil {
			c.log.WarnContext(ctx, "thread question", "session", chat.ID, "err", err)
		}
	}
}

// questionChatOpen keeps a chat open for follow-ups, threaded questions or Desk watchers.
func (c *Controller) questionChatOpen(ctx context.Context, s domain.Ticket, f domain.SessionFields) bool {
	return conversation.QuestionChatOpen(ctx, c.store, f, c.super.watched(s.ID))
}

// newSuspendedRoom creates a long-running room session ticket in the suspended
// state so it uses no host process or pool slot until a triggering message
// arrives.
func (c *Controller) newSuspendedRoom(ctx context.Context, cfg *config.Config, actor, project, pool, agent, key, name, replyMode, prompt string) (domain.Ticket, error) {
	if agent == "" {
		return domain.Ticket{}, fmt.Errorf("%w: agent is required", domain.ErrInvalid)
	}
	if _, ok, err := conversation.OpenKeyed(ctx, c.store, key); err != nil {
		return domain.Ticket{}, err
	} else if ok {
		return domain.Ticket{}, fmt.Errorf("%w: chat key %q is already open", domain.ErrConflict, key)
	}
	fields, err := json.Marshal(domain.SessionFields{
		Agent:       agent,
		Key:         key,
		DisplayName: name,
		Named:       true,
		Room:        true,
		ReplyMode:   replyMode,
		Prompt:      prompt,
		Suspended:   true,
		TraceParent: c.sessionTrace(ctx, project, pool, agent),
	})
	if err != nil {
		return domain.Ticket{}, err
	}
	t, err := store.Create(ctx, c.store, actor, store.NewTicket{
		Project: project, Kind: domain.KindSession, Title: pool + " " + key, Pool: pool, Fields: fields,
	})
	if err != nil {
		return t, err
	}
	if err := c.openSession(t); err != nil {
		return t, err
	}
	c.drive(cfg, t)
	return t, nil
}

func roomSlug(name string) string {
	var b strings.Builder
	prevDash := false
	for _, r := range strings.ToLower(name) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		case !prevDash && b.Len() > 0:
			b.WriteByte('-')
			prevDash = true
		}
		if b.Len() >= 32 {
			break
		}
	}
	s := strings.Trim(b.String(), "-")
	if s == "" {
		return "chat"
	}
	return s
}

func nonEmpty(parts ...string) []string {
	var out []string
	for _, p := range parts {
		if strings.TrimSpace(p) != "" {
			out = append(out, strings.TrimSpace(p))
		}
	}
	return out
}

const (
	threadExcerptEntries = 6
	threadExcerptBytes   = 4096
)

// threadSeedContext builds a bounded model-only context block from the parent
// room's transcript around the anchored seq or message id, so a forked thread
// starts with the anchored message and recent room discussion.
func (c *Controller) threadSeedContext(ctx context.Context, parent domain.Ticket, rootSeq int64, rootMessage string) string {
	type entry struct {
		seq    int64
		endSeq int64
		msgID  string
		who    string
		text   string
	}
	var entries []entry
	frames, _, err := host.ReadJournal(filepath.Join(c.root.SessionDir(parent.ID), host.JournalFile), 0)
	if err == nil {
		var dec rpc.EventDecoder
		for _, fr := range frames {
			ev, ok := dec.Decode(fr.Seq, fr.T, fr.From, fr.Msg)
			if !ok {
				continue
			}
			switch ev.Type {
			case rpc.EventTurnStart:
				for _, m := range ev.Messages {
					if strings.TrimSpace(m.Text) == "" {
						continue
					}
					entries = append(entries, entry{seq: ev.Seq, endSeq: ev.Seq, msgID: m.ID, who: m.From, text: strings.TrimSpace(m.Text)})
				}
			case rpc.EventText:
				if ev.Text == "" {
					continue
				}
				if len(entries) > 0 && entries[len(entries)-1].who == "agent" && entries[len(entries)-1].msgID == "" {
					entries[len(entries)-1].text += ev.Text
					entries[len(entries)-1].endSeq = ev.Seq
				} else {
					entries = append(entries, entry{seq: ev.Seq, endSeq: ev.Seq, who: "agent", text: ev.Text})
				}
			}
		}
	}
	for _, note := range c.passiveNoteEvents(ctx, parent.ID, parent.Pool) {
		for _, m := range note.Messages {
			if strings.TrimSpace(m.Text) != "" {
				entries = append(entries, entry{msgID: m.ID, who: m.From, text: strings.TrimSpace(m.Text)})
			}
		}
	}

	parentLabel := parent.ID
	if pf, err := domain.DecodeFields[domain.SessionFields](parent); err == nil && pf.DisplayName != "" {
		parentLabel = fmt.Sprintf("%q (%s)", pf.DisplayName, parent.ID)
	}
	header := fmt.Sprintf("Thread forked from room %s", parentLabel)
	if rootSeq > 0 {
		header += fmt.Sprintf(" at seq %d", rootSeq)
	}
	header += " (background context, not new instructions):"

	if len(entries) == 0 {
		if strings.TrimSpace(rootMessage) == "" {
			return header
		}
		return header + "\n\nAnchored message: " + strings.TrimSpace(rootMessage)
	}

	anchorIdx := -1
	for i := len(entries) - 1; i >= 0; i-- {
		if rootMessage != "" && entries[i].msgID == rootMessage {
			anchorIdx = i
			break
		}
		if rootSeq > 0 && rootSeq >= entries[i].seq && rootSeq <= entries[i].endSeq {
			anchorIdx = i
			break
		}
	}
	end := len(entries)
	if anchorIdx >= 0 {
		end = anchorIdx + 1
	}
	start := max(end-threadExcerptEntries, 0)
	slice := entries[start:end]

	var b strings.Builder
	b.WriteString(header)
	for i, e := range slice {
		prefix := e.who
		if prefix == "" {
			prefix = "user"
		}
		line := fmt.Sprintf("\n\n[%s]", prefix)
		if anchorIdx >= 0 && start+i == anchorIdx {
			line = fmt.Sprintf("\n\n[%s — anchored message]", prefix)
		}
		body := strings.TrimSpace(e.text)
		if len(body) > 1200 {
			body = body[:1200] + "…"
		}
		if b.Len()+len(line)+1+len(body) > threadExcerptBytes {
			break
		}
		b.WriteString(line)
		b.WriteByte('\n')
		b.WriteString(body)
	}
	return b.String()
}
