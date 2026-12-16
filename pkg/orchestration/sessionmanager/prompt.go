package sessionmanager

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// PromptPart preserves the public prompt format.
type PromptPart = sessionrun.PromptPart

const (
	turnTicket  = sessionrun.TurnTicket
	turnMessage = sessionrun.TurnMessage
)

// Assemble evaluates the prompt rules for a single live or preview turn.
func (c *Manager) Assemble(ctx context.Context, ts sessionrun.Turn, body PromptPart) []PromptPart {
	rules := sessionrun.Rules{Config: c.Config(), Get: c.Store.Get, Root: c.Root.Dir, Log: c.Log, Command: c.RunRuleCommand}
	return rules.Assemble(ctx, ts, body)
}

// Prompt shows the prompt a session's next turn would get, each
// part labeled by source (#205). The turn is the ticket the session
// holds, else the next ready ticket in its pool, else a message turn.
// It runs rule commands but changes nothing: the ticket stays
// unclaimed and a pending system turn stays pending.
func (c *Manager) Prompt(ctx context.Context, sess domain.Ticket) (any, error) {
	f, err := domain.DecodeFields[domain.SessionFields](sess)
	if err != nil {
		return nil, err
	}
	ts := sessionrun.Turn{Session: sess.ID, Pool: sess.Pool, Agent: f.Agent, Project: sess.Project, Kind: turnMessage}
	r := c.Super.lookup(sess.ID)
	delivered := time.Time{}
	if f.Delivered != nil {
		delivered = *f.Delivered
	}
	if r != nil {
		r.mu.Lock()
		ts.System = r.systemDue
		delivered = r.delivered
		r.mu.Unlock()
	}
	pool, havePool := c.Config().Pools[sess.Pool]
	var t *domain.Ticket
	if held, err := c.Store.List(ctx, store.Filter{Holder: sess.ID, Status: domain.StatusInProgress}); err == nil {
		for _, h := range held {
			if h.Kind != domain.KindMessage {
				t = &h
				break
			}
		}
	}
	if t == nil && havePool && !pool.Chat() {
		if ready, err := c.Store.List(ctx, store.Filter{Project: sess.Project, Pool: sess.Pool, Ready: true, Limit: 1}); err == nil && len(ready) > 0 {
			t = &ready[0]
		}
	}
	var body PromptPart
	if t != nil {
		ts.Kind, ts.Ticket, ts.PoolPrompt = turnTicket, t, true
		comments, err := store.Comments(ctx, c.Store, t.ID)
		if err != nil {
			return nil, err
		}
		body = PromptPart{Source: "ticket", Text: TicketPromptText("", *t, comments)}
	} else {
		ts.PoolPrompt = pool.Chat() && delivered.IsZero()
		body = PromptPart{Source: "messages", Text: conversation.EnvelopePlaceholder}
	}
	parts := c.Assemble(ctx, ts, body)
	// Without a runner (right after a restart, before the supervisor
	// respawns it) the record of what the conversation holds is the one
	// stored in the session's fields, which the runner loads on creation.
	sent := f.Injected
	if r != nil {
		r.mu.Lock()
		sent = r.injected
		r.mu.Unlock()
	}
	send, all, _ := sessionrun.Dedupe(c.Config(), sent, parts)
	res := rpc.SessionPromptResult{
		Session: sess.ID, Turn: ts.Kind, Rules: sessionrun.RuleNames(send), Parts: all, Text: sessionrun.RenderParts(all),
	}
	if res.Rules == nil {
		res.Rules = []string{}
	}
	if t != nil {
		res.Ticket = t.ID
	}
	return res, nil
}

// recordInjected adds a turn's rule bytes to the injected-bytes metric,
// by status (new, changed, always, unchanged for skipped, removed).
func (c *Manager) recordInjected(pool string, all []PromptPart) {
	if c.Metrics == nil {
		return
	}
	for _, p := range all {
		if p.Status == "" {
			continue
		}
		c.Metrics.InjectedBytes.Add(c.Context, int64(len(p.Text)), metric.WithAttributes(
			telemetry.AttrPool.String(pool), telemetry.AttrReason.String(p.Status)))
	}
}

const resolutionDelivered = "delivered"

// QueueMessage stores the message before waking the recipient.
func (c *Manager) QueueMessage(ctx context.Context, sess domain.Ticket, id, text string, f domain.MessageFields) (domain.Ticket, error) {
	draft, err := conversation.Message(sess, id, text, f)
	if err != nil {
		return domain.Ticket{}, err
	}
	m, err := store.Create(ctx, c.Store, f.From, draft)
	if err == nil {
		c.Super.WakeRunner(sess.ID)
	}
	return m, err
}

// Inbox returns open messages addressed to this session by id or key, or
// to its pool. interruptOnly limits it to interrupt messages.
func (c *Manager) Inbox(ctx context.Context, id, pool string, interruptOnly bool) []domain.Ticket {
	msgs, err := c.Store.List(ctx, store.Filter{Kind: domain.KindMessage, Status: domain.StatusOpen})
	if err != nil {
		return nil
	}
	var key string
	if t, err := c.Store.Get(ctx, id); err == nil {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
			key = f.Key
		}
	}
	return conversation.Addressed(msgs, conversation.Recipients(id, pool, key), interruptOnly)
}

// deliver takes waiting messages and sends them as one prompt. Each is
// claimed (the first session to claim a pool message wins) and closed as
// delivered before the prompt, so the agent never sees a message as its
// current ticket. Delivery is at most once: a crash mid-prompt loses it.
func (r *runner) deliver(ctx context.Context, conn *acp.ClientSideConnection) error {
	var claimed []domain.Ticket
	attachmentBytes := 0
	for _, m := range r.c.Inbox(ctx, r.id, r.pool, false) {
		f, _ := domain.DecodeFields[domain.MessageFields](m)
		size := 0
		for _, a := range f.Attachments {
			size += a.Size
		}
		if !conversation.FitsBudget(len(claimed), attachmentBytes, size) {
			break
		}
		t, cl, err := r.c.Store.Claim(ctx, m.ID, r.id, r.c.LeaseDur())
		if err != nil {
			continue // another session took it
		}
		if _, err := store.Close(ctx, r.c.Store, "controller", t.ID, &cl, resolutionDelivered); err != nil && !errors.Is(err, domain.ErrClosed) {
			r.log.WarnContext(ctx, "close delivered message", "message", t.ID, "err", err)
			continue
		}
		claimed = append(claimed, t)
		attachmentBytes += size
	}
	if len(claimed) == 0 {
		return nil
	}
	batch, err := sessionrun.Messages(claimed, conversation.AttachmentDir(r.c.Root.Dir, r.id), r.c.Root.SessionDir(r.id))
	if err != nil {
		return err
	}
	// Chat sessions claim no tickets, so the pool prompt would never reach
	// them; it leads their first message turn (again after a respawn).
	poolPrompt := r.c.Config().Pools[r.pool].Chat() && r.delivered.IsZero()
	parts := r.useSend(r.c.Assemble(ctx, r.turnSpec(turnMessage, nil, poolPrompt), batch.Body))
	prompt := batch.Render(parts)
	r.log.InfoContext(ctx, "delivering messages", "messages", sessionrun.TicketIDs(claimed))
	// A message turn can be interrupted too (a chat user sending a
	// correction); the interrupting message is then delivered at once.
	interrupted, err := r.interruptible(ctx, conn, prompt)
	// The turn that took an answer is the asker's reaction (JOB-52).
	r.c.AnswerDelivered(ctx, claimed)
	r.mu.Lock()
	r.delivered = r.c.Clock.Now()
	delivered := r.delivered
	said := r.traffic.Said()
	r.mu.Unlock()
	r.saveOwn("save delivery time", func(f *domain.SessionFields) { f.Delivered = &delivered })
	if err == nil && r.c.Super.IsReadOnly(r.id) {
		// The first turn of an attention chat is its summary (#606, #607).
		r.c.RecordAttentionSummary(ctx, r.id, said)
	}
	if err != nil || !interrupted {
		return err
	}
	return r.deliver(ctx, conn)
}

// interruptible runs a turn while watching for interrupt messages. On one
// it sends session/cancel; the turn then ends and the caller delivers.
// `session restart --now` cancels the turn the same way. A pool whose
// interrupt setting does not allow it (JOB-206) leaves interrupt messages
// for the delivery after the turn; the setting is read per poll, so a
// reload applies to a running turn.
func (r *runner) interruptible(ctx context.Context, conn *acp.ClientSideConnection, prompt sessionrun.Prompt) (bool, error) {
	var interrupted atomic.Bool
	// A cancel sent before this turn is not for it.
	select {
	case <-r.cancelNow:
	default:
	}
	r.inTurn.Store(true)
	defer r.inTurn.Store(false)
	wctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := r.c.Clock.NewTicker(r.c.Options.MessagePoll)
		defer tick.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-r.restartNow:
				r.log.InfoContext(ctx, "restart --now: cancelling turn")
				_ = conn.Cancel(context.WithoutCancel(wctx), acp.CancelNotification{SessionId: r.acpID()})
				return
			case <-r.cancelNow:
				r.log.InfoContext(ctx, "session cancel: cancelling turn")
				_ = conn.Cancel(context.WithoutCancel(wctx), acp.CancelNotification{SessionId: r.acpID()})
				return
			case <-tick.C():
			}
			if r.c.Config().Pools[r.pool].CancelsTurn() && len(r.c.Inbox(wctx, r.id, r.pool, true)) > 0 {
				r.log.InfoContext(ctx, "interrupt message: cancelling turn")
				interrupted.Store(true)
				_ = conn.Cancel(context.WithoutCancel(wctx), acp.CancelNotification{SessionId: r.acpID()})
				return
			}
		}
	}()
	err := r.turn(ctx, conn, prompt)
	stop()
	<-done
	return interrupted.Load(), err
}

// errSuspended: a pre-started chat's host was stopped while idle; the
// session stays open and the runner waits for a message (#606).
var errSuspended = errors.New("session suspended")

// prestarted: the session is a pre-started attention chat.
func (r *runner) prestarted() bool {
	_, f, err := r.c.LoadSession(r.ctx, r.id)
	return err == nil && f.Prestart
}

// suspend stops an idle pre-started chat's host and keeps the session
// open, so it takes no memory until someone clicks or writes. The next
// session() resumes the conversation with session/load and the journal
// keeps the transcript Desk replays.
func (r *runner) suspend(nc net.Conn) error {
	if err := r.c.UpdateSessionFields(r.ctx, r.id, func(f *domain.SessionFields) { f.Suspended = true }); err != nil {
		return err
	}
	r.log.InfoContext(r.ctx, "suspending idle attention chat")
	r.lifecycle("suspend")
	_ = nc.Close()
	r.c.StopHost(r.dir)
	return errSuspended
}

// suspended waits while the session is suspended: until a message for
// it arrives, attention.chat resumes it, or it closes. False when the
// runner is stopping.
func (r *runner) suspended() bool {
	for {
		t, err := r.c.Store.Get(r.ctx, r.id)
		if err == nil {
			f, _ := domain.DecodeFields[domain.SessionFields](t)
			if t.Status == domain.StatusClosed || !f.Suspended {
				return true
			}
			if f.Parked != "" {
				// A parked single-use session (JOB-189) resumes when the
				// supervisor finds a free slot, not for a message. It ends
				// at once when its ticket or pool is gone.
				if _, ended := r.parkEnd(r.ctx, f); ended {
					return true
				}
			} else if len(r.c.Inbox(r.ctx, r.id, r.pool, false)) > 0 {
				if err := r.c.UpdateSessionFields(r.ctx, r.id, func(f *domain.SessionFields) { f.Suspended = false }); err == nil {
					return true
				}
			}
		}
		select {
		case <-r.ctx.Done():
			return false
		case <-r.restartWake:
		case <-r.c.Clock.After(r.c.Options.Poll):
		}
	}
}
