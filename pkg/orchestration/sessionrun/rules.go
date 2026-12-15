// Package sessionrun builds agent prompts and runs ACP turns without owning
// controller locks, scheduling or ticket writes.
package sessionrun

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge/memory"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Prompt rules (#205): operator guidance from config added to the prompts
// of matching sessions. A prompt is assembled from labeled parts, top to
// bottom:
//
//	system rules  (first turn of a host, again after a respawn)
//	before rules  (where the pool prompt goes)
//	pool prompt   (every ticket turn; a chat session's first message turn)
//	after rules   (where the pool prompt goes)
//	turn rules    (every ticket and message turn)
//	ticket or messages
//
// Within a position, rules keep config order (packs first, host last).

// PromptPart is one labeled piece of a turn's prompt (rpc.PromptPart).
type PromptPart = rpc.PromptPart

// Turn kinds (RuleEvent.Turn).
const (
	TurnTicket  = "ticket"
	TurnMessage = "message"
)

// RuleEvent is the JSON a rule command reads on stdin.
type RuleEvent struct {
	Rule    string `json:"rule"`
	At      string `json:"at"`
	Session string `json:"session"`
	Key     string `json:"key,omitempty"` // the session key, e.g. improve:<slug>
	Pool    string `json:"pool,omitempty"`
	Agent   string `json:"agent,omitempty"`
	Project string `json:"project,omitempty"`
	Turn    string `json:"turn"` // ticket or message
	Ticket  string `json:"ticket,omitempty"`
	Run     string `json:"run,omitempty"`
	Step    string `json:"step,omitempty"`
	Repo    string `json:"repo,omitempty"`
}

// Turn says which turn a prompt is assembled for.
type Turn struct {
	Session, Pool, Agent, Project, Kind string
	Ticket                              *domain.Ticket // claimed ticket, for ticket turns only
	System                              bool           // first turn of this host
	PoolPrompt                          bool           // also includes before and after rules
}

// Rules builds prompts without mutating session state. The controller supplies
// the ticket lookup and runs commands under its current isolation policy.
type Rules struct {
	Config  *config.Config
	Get     func(context.Context, string) (domain.Ticket, error)
	Root    string
	Log     *slog.Logger
	Command func(ctx context.Context, pool, command string, in io.Reader, out, stderr io.Writer) error
}

// ruleSubject fills the match subject for a turn. Run, workflow and step
// come from the step ticket's fields and its run's; repo from
// meta.github.repo (#183).
func (rules Rules) ruleSubject(ctx context.Context, ts Turn) (config.RuleSubject, RuleEvent) {
	cfg := rules.Config
	p := cfg.Pools[ts.Pool]
	s := config.RuleSubject{
		Pool: ts.Pool, Agent: ts.Agent, Project: ts.Project,
		Packs: cfg.PoolPacks(ts.Pool), Chat: p.Chat(),
	}
	ev := RuleEvent{Session: ts.Session, Pool: ts.Pool, Agent: ts.Agent, Project: ts.Project, Turn: ts.Kind}
	if ts.Session != "" {
		if st, err := rules.Get(ctx, ts.Session); err == nil {
			if f, err := domain.DecodeFields[domain.SessionFields](st); err == nil {
				s.Key, ev.Key = f.Key, f.Key
			}
		}
	}
	if ts.Ticket == nil {
		return s, ev
	}
	t := *ts.Ticket
	s.Ticket, s.Labels = true, t.Labels
	ev.Ticket = t.ID
	s.Repo = metaRepo(t)
	ev.Repo = s.Repo
	if t.Kind == domain.KindStep {
		if f, err := domain.DecodeFields[domain.StepFields](t); err == nil {
			s.Step, ev.Step, ev.Run = f.Step, f.Step, f.Run
			if run, err := rules.Get(ctx, f.Run); err == nil {
				if rf, err := domain.DecodeFields[domain.RunFields](run); err == nil {
					s.Workflow = rf.Workflow
				}
			}
		}
	}
	return s, ev
}

// metaRepo is meta.github.repo ("owner/name"), or "".
func metaRepo(t domain.Ticket) string {
	var m struct {
		GitHub struct {
			Repo string `json:"repo"`
		} `json:"github"`
	}
	if len(t.Meta) == 0 || json.Unmarshal(t.Meta, &m) != nil {
		return ""
	}
	return m.GitHub.Repo
}

// Assemble builds the labeled parts of a turn's prompt. body is the
// ticket or messages part. It runs rule commands.
func (rules Rules) Assemble(ctx context.Context, ts Turn, body PromptPart) []PromptPart {
	cfg := rules.Config
	subj, ev := rules.ruleSubject(ctx, ts)
	byAt := map[string][]PromptPart{}
	for _, r := range cfg.PromptRules {
		switch r.At {
		case config.RuleSystem:
			if !ts.System {
				continue
			}
		case config.RuleBefore, config.RuleAfter:
			if !ts.PoolPrompt {
				continue
			}
		}
		if !r.Match.Matches(subj) {
			continue
		}
		text := strings.TrimSpace(r.Text)
		if r.Command != "" {
			e := ev
			e.Rule, e.At = r.Name, r.At
			if out := rules.runRuleCommand(ctx, r, e); out != "" {
				text = strings.TrimSpace(text + "\n\n" + out)
			}
		}
		if r.Memory != nil {
			if out := rules.ruleMemory(r, subj); out != "" {
				text = strings.TrimSpace(text + "\n\n" + out)
			}
		}
		if text == "" {
			continue
		}
		byAt[r.At] = append(byAt[r.At], PromptPart{Source: "rule:" + r.Name, Text: text})
	}
	var parts []PromptPart
	parts = append(parts, byAt[config.RuleSystem]...)
	parts = append(parts, byAt[config.RuleBefore]...)
	if pp := strings.TrimSpace(cfg.Pools[ts.Pool].Prompt); ts.PoolPrompt && pp != "" {
		parts = append(parts, PromptPart{Source: "pool", Text: pp})
	}
	parts = append(parts, byAt[config.RuleAfter]...)
	parts = append(parts, byAt[config.RuleTurn]...)
	return append(parts, body)
}

// JoinParts is the prompt text sent to the agent.
func JoinParts(parts []PromptPart) string {
	s := make([]string, 0, len(parts))
	for _, p := range parts {
		if p.Text != "" {
			s = append(s, p.Text)
		}
	}
	return strings.Join(s, "\n\n")
}

// RuleNames lists the rules among parts, for the prompt's _meta.
func RuleNames(parts []PromptPart) []string {
	var out []string
	for _, p := range parts {
		if n, ok := strings.CutPrefix(p.Source, "rule:"); ok {
			out = append(out, n)
		}
	}
	return out
}

// RenderParts is `session prompt` output: each part under a label, with
// its injection status; a skipped part shows no text.
func RenderParts(parts []PromptPart) string {
	var b strings.Builder
	for i, p := range parts {
		if i > 0 {
			b.WriteString("\n")
		}
		switch p.Status {
		case "":
			fmt.Fprintf(&b, "=== %s ===\n%s\n", p.Source, p.Text)
		case injectUnchanged:
			fmt.Fprintf(&b, "=== %s (unchanged, not sent) ===\n", p.Source)
		default:
			fmt.Fprintf(&b, "=== %s (%s) ===\n%s\n", p.Source, p.Status, p.Text)
		}
	}
	return b.String()
}

// ruleMemory renders a memory rule for the turn's repo and pool (#266).
// An empty or missing dir adds nothing; files over the cap are cut and
// logged at WARN so `jobshop memory check` finds them.
func (rules Rules) ruleMemory(r config.PromptRule, subj config.RuleSubject) string {
	dir := r.Memory.Dir
	if dir == "" {
		return ""
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(rules.Root, dir)
	}
	out, over, err := memory.Render(dir, memory.Scope{Repo: subj.Repo, Pool: subj.Pool}, r.Memory.Cap)
	if err != nil {
		rules.Log.Warn("prompt rule memory", "rule", r.Name, "dir", dir, "err", err)
		return ""
	}
	for _, f := range over {
		rules.Log.Warn("memory file over cap, truncated", "rule", r.Name, "file", f.Path, "chars", f.Chars, "cap", r.Memory.Cap)
	}
	return out
}
