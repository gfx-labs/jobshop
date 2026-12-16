package hooksvc

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// MetaPack marks ask-human tickets filed by a hook, keyed so a
// repeated guard call finds the same ticket.
const MetaPack = "hook"

// Run runs every hook for the event in config order and returns the
// first answer that is not allow. No hooks means allow.
func (s *Service) Run(ctx context.Context, cfg *config.Config, ev hooks.GuardEvent) hooks.Answer {
	for _, h := range cfg.Hooks {
		if !h.Applies(ev.On, ev.Action, ev.Pool) {
			continue
		}
		var a hooks.Answer
		if h.Handler != "" {
			a = s.runHookHandler(ctx, cfg, h, ev)
		} else {
			a = (hooks.Runner{Dir: s.deps.Dir, After: s.deps.After, Executor: hookCommands{s: s, cfg: cfg}}).Run(ctx, h, ev)
		}
		if a.Decision != domain.GuardAllow {
			s.deps.Log.InfoContext(ctx, "hook decision", "on", ev.On, "action", ev.Action, "session", ev.Session,
				"decision", a.Decision, "reason", a.Reason)
			return a
		}
	}
	return hooks.Answer{Decision: domain.GuardAllow}
}

// GuardResult includes the approval ticket when a human decision was requested.
type GuardResult struct{ Decision, Reason, Ticket string }

// Guard reuses a human decision for the same actor, action and target.
func (s *Service) Guard(ctx context.Context, actor string, ev hooks.GuardEvent) (GuardResult, error) {
	ev.On = config.HookAction
	if ev.Action == config.HookMerge {
		ev.On = config.HookMerge
	}
	key := strings.Join([]string{actor, ev.Action, ev.Target}, "/")
	if r, ok := s.AskedHuman(ctx, key); ok {
		return r, nil
	}
	a := s.Run(ctx, s.CurrentHooks().Config, ev)
	r := GuardResult{Decision: a.Decision, Reason: a.Reason}
	if a.Decision == domain.GuardAskHuman {
		t, err := s.fileAskHuman(ctx, ev, key, a.Reason)
		if err != nil {
			return GuardResult{}, err
		}
		r.Ticket = t.ID
	}
	return r, nil
}

// AskedHuman returns the answer of an earlier ask_human ticket for key.
func (s *Service) AskedHuman(ctx context.Context, key string) (GuardResult, bool) {
	seen, err := s.tickets.List(ctx, store.Filter{MetaPack: MetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
	if err != nil || len(seen) == 0 {
		return GuardResult{}, false
	}
	t := seen[0]
	r := GuardResult{Ticket: t.ID}
	switch {
	case t.Status != domain.StatusClosed:
		r.Decision, r.Reason = domain.GuardAskHuman, "waiting for a human on "+t.ID
	case t.Resolution == "done":
		r.Decision, r.Reason = domain.GuardAllow, "approved on "+t.ID
	default:
		r.Decision, r.Reason = domain.GuardDeny, fmt.Sprintf("refused on %s (%s)", t.ID, t.Resolution)
	}
	return r, true
}

func (s *Service) fileAskHuman(ctx context.Context, ev hooks.GuardEvent, key, reason string) (domain.Ticket, error) {
	// session, ticket and reason tell an escalation chat who asked and why.
	short := strings.TrimSpace(reason)
	if len(short) > maxReasonMeta {
		short = short[:maxReasonMeta] + "..."
	}
	hm := map[string]string{"key": key, "session": ev.Session, "reason": short}
	if ev.Ticket != nil {
		hm["ticket"] = ev.Ticket.ID
	}
	meta, err := json.Marshal(map[string]map[string]string{MetaPack: hm})
	if err != nil {
		return domain.Ticket{}, err
	}
	var b strings.Builder
	fmt.Fprintf(&b, "A guardrail hook asks a human before session %s does %q", ev.Session, ev.Action)
	if ev.Target != "" {
		fmt.Fprintf(&b, " on %s", ev.Target)
	}
	fmt.Fprintf(&b, ".\n\nReason: %s\n", reason)
	if ev.Detail != "" {
		fmt.Fprintf(&b, "\nDetail: %s\n", ev.Detail)
	}
	if ev.Ticket != nil {
		fmt.Fprintf(&b, "\nSession ticket: %s %s\n", ev.Ticket.ID, ev.Ticket.Title)
	}
	b.WriteString("\nClose done to allow, close with any other resolution to deny.")
	prio := 1
	project := ev.Project
	if project == "" {
		project = s.CurrentHooks().Config.DefaultProject
	}
	t, err := store.Create(ctx, s.tickets, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Approve " + ev.Action + " by " + ev.Session,
		Body: b.String(), Priority: &prio, Labels: []string{triggers.NeedsHumanLabel}, Meta: meta,
	})

	if err == nil {
		s.deps.HoldChat(ctx, t.ID)
	}
	return t, err
}

// maxReasonMeta bounds a hook reason kept in meta.hook.
const maxReasonMeta = 500
