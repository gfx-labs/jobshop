package control

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	acp "github.com/coder/acp-go-sdk"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const resolutionDelivered = "delivered"

// inbox returns open messages addressed to this session by id or key, or
// to its pool. interruptOnly limits it to interrupt messages.
func (c *Controller) inbox(ctx context.Context, id, pool string, interruptOnly bool) []domain.Ticket {
	msgs, err := c.store.List(ctx, store.Filter{Kind: domain.KindMessage, Status: domain.StatusOpen, Limit: store.NoLimit})
	if err != nil {
		return nil
	}
	var key string
	if t, err := c.store.Get(ctx, id); err == nil {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
			key = f.Key
		}
	}
	return conversation.Addressed(msgs, conversation.Recipients(id, pool, key), interruptOnly)
}

func hasTriggeringMessage(msgs []domain.Ticket) bool {
	for _, m := range msgs {
		if f, err := domain.DecodeFields[domain.MessageFields](m); err == nil && !f.Passive {
			return true
		}
	}
	return false
}

// passiveNoteEvents returns open passive (human-only) room messages addressed
// to session id as EventNote session events so subscribers see them in real
// time before an agent turn claims them.
func (c *Controller) passiveNoteEvents(ctx context.Context, id, pool string) []rpc.SessionEvent {
	waiting := c.inbox(ctx, id, pool, false)
	var out []rpc.SessionEvent
	for _, m := range waiting {
		f, err := domain.DecodeFields[domain.MessageFields](m)
		if err != nil || !f.Passive {
			continue
		}
		text := strings.TrimSpace(strings.Join([]string{m.Title, m.Body}, "\n"))
		at := m.CreatedAt
		out = append(out, rpc.SessionEvent{
			Session:  id,
			Type:     rpc.EventNote,
			Time:     &at,
			Text:     text,
			Messages: []rpc.PromptMessage{{ID: m.ID, From: f.From, Text: text, Origin: f.Origin, Passive: true}},
		})
	}
	return out
}

// deliver takes waiting messages and sends them as one prompt. Each is
// claimed (the first session to claim a pool message wins) and closed as
// delivered before the prompt, so the agent never sees a message as its
// current ticket. Delivery is at most once: a crash mid-prompt loses it.
func (r *runner) deliver(ctx context.Context, conn *acp.ClientSideConnection) error {
	waiting := r.c.inbox(ctx, r.id, r.pool, false)
	if !hasTriggeringMessage(waiting) {
		return nil
	}
	var claimed []domain.Ticket
	attachmentBytes := 0
	for _, m := range waiting {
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
	batch, err := buildMessagesPrompt(claimed, conversation.AttachmentDir(r.c.root.Dir, r.id), r.c.root.SessionDir(r.id))
	if err != nil {
		return err
	}
	// Chat sessions claim no tickets, so the pool prompt would never reach
	// them; it leads their first message turn (again after a respawn).
	cfg := r.c.config()
	poolPrompt := cfg.Pools[r.pool].Chat() && r.delivered.IsZero()
	ts := r.turnSpec(turnMessage, nil, poolPrompt)
	ts.senders = messageSenders(claimed)
	parts := r.useSend(r.c.assemblePrompt(ctx, cfg, ts, batch.body))
	prompt := batch.render(parts)
	r.log.InfoContext(ctx, "delivering messages", "messages", ticketIDs(claimed))
	// A message turn can be interrupted too (a chat user sending a
	// correction); the interrupting message is then delivered at once.
	interrupted, err := r.interruptible(ctx, conn, prompt)
	// The turn that took an answer is the asker's reaction (JOB-52).
	r.c.answerDelivered(ctx, claimed)
	r.mu.Lock()
	r.delivered = r.c.now()
	delivered := r.delivered
	said := r.traffic.Said()
	r.mu.Unlock()
	r.saveOwn("save delivery time", func(f *domain.SessionFields) { f.Delivered = &delivered })
	if err == nil && r.c.super.isReadOnly(r.id) {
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
func (r *runner) interruptible(ctx context.Context, conn *acp.ClientSideConnection, prompt turnPrompt) (bool, error) {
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
			if r.c.config().Pools[r.pool].CancelsTurn() && len(r.c.inbox(wctx, r.id, r.pool, true)) > 0 {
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

// messagesPrompt separates the model's envelope from the original messages
// shown in Desk. The controller injects rules before rendering the result.
type messagesPrompt struct {
	body               rpc.PromptPart
	attachments        []acp.ContentBlock
	presentation       *rpc.PromptPresentation
	context, generated []string
}

// buildMessagesPrompt renders claimed messages and prepares their attachments.
func buildMessagesPrompt(claimed []domain.Ticket, attachDir, sessionDir string) (messagesPrompt, error) {
	var batch messagesPrompt
	var elements []string
	var msgCtx []string
	var generated []string
	presentation := &rpc.PromptPresentation{Version: 1}
	for _, m := range claimed {
		f, _ := domain.DecodeFields[domain.MessageFields](m)
		attached, content, err := conversation.PromptAttachments(attachDir, sessionDir, m, f.Attachments)
		if err != nil {
			return messagesPrompt{}, err
		}
		batch.attachments = append(batch.attachments, content...)
		if f.Context != "" {
			msgCtx = append(msgCtx, f.Context)
		}
		if m.Title == "" && m.Body == "" && attached == "" {
			continue // context only
		}
		// The envelope text is the title, the body on the next line and the
		// attachment lines, as the plain-text form had them.
		text := m.Title
		if m.Body != "" {
			text += "\n" + m.Body
		}
		text += attached
		elements = append(elements, conversation.MessageElementWithOrigin(f.From, m.ID, text, f.Origin))
		// Desk shows the original text, never the envelope.
		original := strings.TrimSpace(strings.Join([]string{m.Title, m.Body}, "\n") + attached)
		if f.From == "controller" {
			generated = append(generated, original)
		} else {
			presentation.Messages = append(presentation.Messages, rpc.PromptMessage{ID: m.ID, From: f.From, Text: original, Origin: f.Origin, Passive: f.Passive})
		}
	}

	batch.body = rpc.PromptPart{Source: "messages", Text: conversation.Envelope(elements)}
	batch.presentation, batch.context, batch.generated = presentation, msgCtx, generated
	return batch, nil
}

// render returns the visible prompt and a separate model-only context.
func (batch messagesPrompt) render(parts []rpc.PromptPart) turnPrompt {
	p := turnPrompt{text: joinParts(parts), attachments: batch.attachments, presentation: batch.presentation}
	var background []rpc.PromptPart
	for _, part := range parts {
		if part.Source != "messages" {
			background = append(background, part)
		}
	}
	batch.presentation.Context = strings.TrimSpace(joinParts(background) + "\n\n" + strings.Join(batch.context, "\n\n") + "\n\n" + strings.Join(batch.generated, "\n\n"))

	if len(batch.context) > 0 {
		// A message with context is background for the model: the pool
		// prompt, rules and the context go in one block the conversation
		// view does not show, and only the message text stays visible.
		p.text = joinParts(parts[len(parts)-1:])
		p.context = joinParts(append(parts[:len(parts)-1:len(parts)-1], rpc.PromptPart{Text: strings.Join(batch.context, "\n\n")}))
	}
	return p
}
