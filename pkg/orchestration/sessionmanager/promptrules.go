package sessionmanager

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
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
		comments, err := c.Store.Comments(ctx, t.ID)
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
