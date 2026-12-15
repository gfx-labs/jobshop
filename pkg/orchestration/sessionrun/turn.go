package sessionrun

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Prompt carries all inputs to one turn, including the model-only context
// and the presentation journaled for Desk. Retries reuse these inputs.
type Prompt struct {
	Text, Context         string
	Attachments           []acp.ContentBlock
	Presentation          *rpc.PromptPresentation
	Ticket, Model, Effort string
	Rules                 []string
}

func (p *Prompt) prepend(text, contextText string) {
	p.Text = text + "\n\n" + p.Text
	if p.Presentation != nil {
		p.Presentation.Context = strings.TrimSpace(p.Presentation.Context + "\n\n" + contextText)
	}
}

func (p *Prompt) seed(summary string) {
	if summary != "" {
		p.prepend(summary+"\n\n"+host.SummaryEnd, summary)
	}
}

func (p *Prompt) prepare(resumed bool, summary string) map[string]any {
	if resumed {
		p.prepend(RecoveryNote, RecoveryNote)
	}
	p.seed(summary)
	if p.Context != "" {
		p.Text = strings.TrimSpace(rpc.ContextOpen + "\n" + p.Context + "\n" + rpc.ContextClose + "\n\n" + p.Text)
	}
	if p.Presentation == nil {
		p.Presentation = &rpc.PromptPresentation{Version: 1, Context: p.Text}
	}
	m := map[string]any{rpc.MetaPresentation: p.Presentation}
	if p.Ticket != "" {
		m[journal.MetaTicket] = p.Ticket
	}
	if len(p.Rules) > 0 {
		m["jobshop/rules"] = p.Rules
	}
	if p.Model != "" {
		m[journal.MetaModel] = p.Model
	}
	if p.Effort != "" {
		m[journal.MetaEffort] = p.Effort
	}
	return m
}

// ErrAgentStuck asks the controller to respawn the host with claims intact.
var ErrAgentStuck = errors.New("agent stuck busy")

// Agent drives the ACP exchange. The controller owns conversation replacement
// and durable backoff state, including how to handle shutdown during a retry.
type Agent struct {
	Conn       *acp.ClientSideConnection
	SessionID  func() acp.SessionId
	Replace    func() (summary string, err error)
	SetBackoff func(time.Time)
	Clock      clock.Clock
	Backoff    time.Duration
	Log        *slog.Logger
}

// LimitTurn cancels only on a turn timeout. Controller shutdown disconnects
// from the host without interrupting a turn the next controller may adopt.
func (a Agent) LimitTurn(ctx context.Context, timeout time.Duration) func() {
	tctx, cancel := context.WithTimeout(ctx, timeout)
	stop := context.AfterFunc(tctx, func() {
		if ctx.Err() == nil {
			_ = a.Conn.Cancel(context.Background(), acp.CancelNotification{SessionId: a.SessionID()})
		}
	})
	return func() { stop(); cancel() }
}

// Send retries the same turn. A lost conversation can be replaced once,
// and only transport failures have a retry cap. Rate limits wait indefinitely.
func (a Agent) Send(ctx context.Context, p Prompt, resumed bool, summary string) (acp.PromptResponse, error) {
	const providerNetRetries = 6
	meta := p.prepare(resumed, summary)
	busyRetries, netRetries := 0, 0
	replaced := false
	wait := a.Backoff
	var res acp.PromptResponse
	var err error
prompt:
	for {
		res, err = a.Conn.Prompt(context.WithoutCancel(ctx), acp.PromptRequest{
			SessionId: a.SessionID(),
			Prompt:    append([]acp.ContentBlock{acp.TextBlock(p.Text)}, p.Attachments...),
			Meta:      meta,
		})
		switch {
		case err == nil || ctx.Err() != nil:
			break prompt
		case !replaced && session.UnknownSession(err):
			replaced = true
			a.Log.WarnContext(ctx, "agent does not know the ACP session, starting a new conversation", "acp_session", a.SessionID(), "err", err)
			summary, err = a.Replace()
			if err != nil {
				return res, err
			}
			p.seed(summary)
			continue
		case session.AgentBusy(err):
			if busyRetries == 3 {
				return res, ErrAgentStuck
			}
			busyRetries++
			a.Log.WarnContext(ctx, "agent still busy with an earlier prompt, cancelling it", "attempt", busyRetries, "err", err)
			_ = a.Conn.Cancel(context.WithoutCancel(ctx), acp.CancelNotification{SessionId: a.SessionID()})
			select {
			case <-ctx.Done():
				return res, ctx.Err()
			case <-a.Clock.After(a.Backoff):
			}
			continue
		case session.ProviderUnreachable(err):
			if netRetries == providerNetRetries {
				break prompt
			}
			netRetries++
			a.Log.WarnContext(ctx, "provider unreachable, backing off", "attempt", netRetries, "wait", wait, "err", err)
		case session.RateLimited(err):
			a.Log.WarnContext(ctx, "provider rate limited, backing off", "wait", wait, "err", err)
		default:
			break prompt
		}
		a.SetBackoff(a.Clock.Now().Add(wait))
		select {
		case <-ctx.Done():
			a.SetBackoff(time.Time{})
			return res, ctx.Err()
		case <-a.Clock.After(wait):
		}
		wait = min(wait*2, 15*a.Backoff)
	}
	a.SetBackoff(time.Time{})
	if err != nil {
		return res, fmt.Errorf("session/prompt: %w", err)
	}
	return res, nil
}
