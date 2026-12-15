package control

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// PromptPart preserves the public prompt format.
type PromptPart = sessionrun.PromptPart

// RuleEvent preserves the public command format.
type RuleEvent = sessionrun.RuleEvent

const (
	turnTicket  = sessionrun.TurnTicket
	turnMessage = sessionrun.TurnMessage
)

type turnSpec struct {
	session, pool, agent, project, kind string
	ticket                              *domain.Ticket
	system, poolPrompt                  bool
}

func (c *Controller) assemble(ctx context.Context, ts turnSpec, body PromptPart) []PromptPart {
	rules := sessionrun.Rules{Config: c.config(), Get: c.store.Get, Root: c.root.Dir, Log: c.log, Command: c.runRuleCommand}
	return rules.Assemble(ctx, sessionrun.Turn{Session: ts.session, Pool: ts.pool, Agent: ts.agent, Project: ts.project, Kind: ts.kind, Ticket: ts.ticket, System: ts.system, PoolPrompt: ts.poolPrompt}, body)
}

// Rule commands inherit the current pool isolation policy, just like the agent.
func (c *Controller) runRuleCommand(ctx context.Context, pool, command string, in io.Reader, out, stderr io.Writer) error {
	cfg := c.config()
	ic := isolatedCmd{argv: shArgv(command), pool: pool, stdin: in, stdout: out, stderr: stderr, name: "rule", cfg: cfg}
	if !c.isolates(cfg, pool) {
		ic.pool, ic.dir = "", c.root.Dir
	}
	ex, err := c.runIsolated(ctx, ic)
	if err == nil && (ex.ExitCode != 0 || ex.Signal != "") {
		return fmt.Errorf("exit %s", exitText(ex))
	}
	return err
}

func joinParts(parts []PromptPart) string   { return sessionrun.JoinParts(parts) }
func ruleNames(parts []PromptPart) []string { return sessionrun.RuleNames(parts) }
func renderParts(parts []PromptPart) string { return sessionrun.RenderParts(parts) }
func dedupe(cfg *config.Config, sent map[string]string, parts []PromptPart) ([]PromptPart, []PromptPart, map[string]string) {
	return sessionrun.Dedupe(cfg, sent, parts)
}

// sessionPrompt shows the prompt a session's next turn would get, each
// part labeled by source (#205). The turn is the ticket the session
// holds, else the next ready ticket in its pool, else a message turn.
// It runs rule commands but changes nothing: the ticket stays
// unclaimed and a pending system turn stays pending.
func (c *Controller) sessionPrompt(ctx context.Context, sc scope, p rpc.SessionPromptParams) (any, error) {
	if err := requireAdmin(sc, "session prompt"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	sess, err := c.openSessionTicket(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	f, err := domain.DecodeFields[domain.SessionFields](sess)
	if err != nil {
		return nil, err
	}
	ts := turnSpec{session: sess.ID, pool: sess.Pool, agent: f.Agent, project: sess.Project, kind: turnMessage}
	c.mu.Lock()
	r := c.runners[sess.ID]
	c.mu.Unlock()
	delivered := time.Time{}
	if f.Delivered != nil {
		delivered = *f.Delivered
	}
	if r != nil {
		r.mu.Lock()
		ts.system = r.systemDue
		delivered = r.delivered
		r.mu.Unlock()
	}
	pool, havePool := c.config().Pools[sess.Pool]
	var t *domain.Ticket
	if held, err := c.store.List(ctx, store.Filter{Holder: sess.ID, Status: domain.StatusInProgress}); err == nil {
		for _, h := range held {
			if h.Kind != domain.KindMessage {
				t = &h
				break
			}
		}
	}
	if t == nil && havePool && !pool.Chat() {
		if ready, err := c.store.List(ctx, store.Filter{Project: sess.Project, Pool: sess.Pool, Ready: true, Limit: 1}); err == nil && len(ready) > 0 {
			t = &ready[0]
		}
	}
	var body PromptPart
	if t != nil {
		ts.kind, ts.ticket, ts.poolPrompt = turnTicket, t, true
		comments, err := store.Comments(ctx, c.store, t.ID)
		if err != nil {
			return nil, err
		}
		body = PromptPart{Source: "ticket", Text: ticketPromptText("", *t, comments)}
	} else {
		ts.poolPrompt = pool.Chat() && delivered.IsZero()
		body = PromptPart{Source: "messages", Text: conversation.EnvelopePlaceholder}
	}
	parts := c.assemble(ctx, ts, body)
	// Without a runner (right after a restart, before the supervisor
	// respawns it) the record of what the conversation holds is the one
	// stored in the session's fields, which the runner loads on creation.
	sent := f.Injected
	if r != nil {
		r.mu.Lock()
		sent = r.injected
		r.mu.Unlock()
	}
	send, all, _ := dedupe(c.config(), sent, parts)
	res := rpc.SessionPromptResult{
		Session: sess.ID, Turn: ts.kind, Rules: ruleNames(send), Parts: all, Text: renderParts(all),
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
func (c *Controller) recordInjected(pool string, all []PromptPart) {
	if c.metrics == nil {
		return
	}
	for _, p := range all {
		if p.Status == "" {
			continue
		}
		c.metrics.InjectedBytes.Add(c.ctx, int64(len(p.Text)), metric.WithAttributes(
			telemetry.AttrPool.String(pool), telemetry.AttrReason.String(p.Status)))
	}
}
