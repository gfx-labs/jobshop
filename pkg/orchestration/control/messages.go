package control

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"

	acp "github.com/coder/acp-go-sdk"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

const resolutionDelivered = "delivered"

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

// recipientPool is the pool of the open session to names by id or key, or
// "" when none does.
func (c *Controller) recipientPool(ctx context.Context, to string) string {
	if t, err := c.store.Get(ctx, to); err == nil {
		if t.Kind == domain.KindSession {
			return t.Pool
		}
		return ""
	}
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return ""
	}
	for _, t := range open {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil && f.Key == to {
			return t.Pool
		}
	}
	return ""
}

// inbox returns open messages addressed to this session by id or key, or
// to its pool. interruptOnly limits it to interrupt messages.
func (r *runner) inbox(ctx context.Context, interruptOnly bool) []domain.Ticket {
	msgs, err := r.c.store.List(ctx, store.Filter{Kind: domain.KindMessage, Status: domain.StatusOpen})
	if err != nil {
		return nil
	}
	var key string
	if t, err := r.c.store.Get(ctx, r.id); err == nil {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
			key = f.Key
		}
	}
	return conversation.Addressed(msgs, conversation.Recipients(r.id, r.pool, key), interruptOnly)
}

// deliver takes waiting messages and sends them as one prompt. Each is
// claimed (the first session to claim a pool message wins) and closed as
// delivered before the prompt, so the agent never sees a message as its
// current ticket. Delivery is at most once: a crash mid-prompt loses it.
func (r *runner) deliver(ctx context.Context, conn *acp.ClientSideConnection) error {
	defer func() { r.promptAttachments = nil }()
	var claimed []domain.Ticket
	attachmentBytes := 0
	for _, m := range r.inbox(ctx, false) {
		f, _ := domain.DecodeFields[domain.MessageFields](m)
		size := 0
		for _, a := range f.Attachments {
			size += a.Size
		}
		if !conversation.FitsBudget(len(claimed), attachmentBytes, size) {
			break
		}
		t, cl, err := r.c.store.Claim(ctx, m.ID, r.id, r.c.leaseDur())
		if err != nil {
			continue // another session took it
		}
		if _, err := store.Close(ctx, r.c.store, "controller", t.ID, &cl, resolutionDelivered); err != nil && !errors.Is(err, domain.ErrClosed) {
			r.log.WarnContext(ctx, "close delivered message", "message", t.ID, "err", err)
			continue
		}
		claimed = append(claimed, t)
		attachmentBytes += size
	}
	if len(claimed) == 0 {
		return nil
	}
	batch, err := sessionrun.Messages(claimed, r.c.attachmentDir(r.id), r.c.root.SessionDir(r.id))
	if err != nil {
		return err
	}
	// Chat sessions claim no tickets, so the pool prompt would never reach
	// them; it leads their first message turn (again after a respawn).
	poolPrompt := r.c.config().Pools[r.pool].Chat() && r.delivered.IsZero()
	parts := r.useSend(r.c.assemble(ctx, r.turnSpec(turnMessage, nil, poolPrompt), batch.Body))
	text, modelContext := batch.Render(parts)
	r.context, r.promptAttachments, r.promptPresentation = modelContext, batch.Attachments, batch.Presentation
	r.log.InfoContext(ctx, "delivering messages", "messages", ids(claimed))
	// A message turn can be interrupted too (a chat user sending a
	// correction); the interrupting message is then delivered at once.
	interrupted, err := r.interruptible(ctx, conn, text)
	// The turn that took an answer is the asker's reaction (JOB-52).
	r.c.answerDelivered(ctx, claimed)
	r.mu.Lock()
	r.delivered = r.c.now()
	delivered := r.delivered
	said := r.traffic.Said()
	r.mu.Unlock()
	r.saveOwn("save delivery time", func(f *domain.SessionFields) { f.Delivered = &delivered })
	if err == nil && r.c.isReadOnly(r.id) {
		// The first turn of an attention chat is its summary (#606, #607).
		r.c.recordAttentionSummary(ctx, r.id, said)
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
func (r *runner) interruptible(ctx context.Context, conn *acp.ClientSideConnection, text string) (bool, error) {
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
		tick := r.c.clk().NewTicker(r.c.opt.MessagePoll)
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
			if r.c.config().Pools[r.pool].CancelsTurn() && len(r.inbox(wctx, true)) > 0 {
				r.log.InfoContext(ctx, "interrupt message: cancelling turn")
				interrupted.Store(true)
				_ = conn.Cancel(context.WithoutCancel(wctx), acp.CancelNotification{SessionId: r.acpID()})
				return
			}
		}
	}()
	err := r.turn(ctx, conn, text)
	stop()
	<-done
	return interrupted.Load(), err
}
