package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge/memory"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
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

// Turn kinds (ruleEvent.Turn).
const (
	turnTicket  = "ticket"
	turnMessage = "message"

	// Recent comments in a ticket prompt: a routed-back ticket's finding lives
	// in a comment, and an agent that only sees the body redoes the work or
	// stalls (#67, #70).
	promptComments    = 3
	promptCommentSize = 2000

	// poolKey and roomKey record the pool and room prompts in the injected map.
	// Neither is a rule name, so they never get a removal notice.
	poolKey = "@pool"
	roomKey = "@room"

	// Part statuses (rpc.PromptPart.Status) for rule parts.
	injectNew       = "new"
	injectChanged   = "changed"
	injectUnchanged = "unchanged" // skipped
	injectAlways    = "always"
	injectRemoved   = "removed"

	// recoveryNote opens the first prompt after a host respawn. The agent may
	// have pushed, commented or closed before it stopped, and repeating that
	// (a second PR, a duplicate comment) is worse than checking first.
	recoveryNote = "Note: this session was resumed after a restart, crash, respawn or deploy. " +
		"Before repeating any outside action (push, PR, issue or ticket comment, close), " +
		"check your worktree (`git status`, `git log`), the remote branch and GitHub, " +
		"and `jobshop ticket show` for what already happened."
)

type ruleCommandFunc func(ctx context.Context, pool, command string, in io.Reader, out, stderr io.Writer) error

// ruleEvent is the JSON a rule command reads on stdin.
type ruleEvent struct {
	Rule          string              `json:"rule"`
	At            string              `json:"at"`
	Session       string              `json:"session"`
	Key           string              `json:"key,omitempty"` // the session key, e.g. improve:<slug>
	Room          string              `json:"room,omitempty"`
	ParentSession string              `json:"parent_session,omitempty"`
	Pool          string              `json:"pool,omitempty"`
	Agent         string              `json:"agent,omitempty"`
	Project       string              `json:"project,omitempty"`
	Turn          string              `json:"turn"` // ticket or message
	Ticket        string              `json:"ticket,omitempty"`
	Run           string              `json:"run,omitempty"`
	Step          string              `json:"step,omitempty"`
	Repo          string              `json:"repo,omitempty"`
	Senders       []config.RuleSender `json:"senders,omitempty"`
}

// promptTurn says which turn a prompt is assembled for.
type promptTurn struct {
	session, pool, agent, project, kind string
	ticket                              *domain.Ticket // claimed ticket, for ticket turns only
	senders                             []string       // MessageFields.From actors, for message turns only
	system                              bool           // first turn of this host
	poolPrompt                          bool           // also includes before and after rules
}

// resolveSenders turns raw MessageFields.From actor strings into deduplicated
// RuleSenders. Desk users (desk:<user>) match by <user> and inherit their
// desk.access role and tags; the unauthenticated admin socket gets RoleAdmin;
// other actors (controller, sessions, gateways) keep their actor name with no
// Desk role or tags.
func resolveSenders(cfg *config.Config, froms []string) []config.RuleSender {
	if len(froms) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(froms))
	out := make([]config.RuleSender, 0, len(froms))
	for _, from := range froms {
		if from == "" {
			continue
		}
		if u, ok := cfg.Desk.CanonicalUser(from); ok {
			if seen[u] {
				continue
			}
			seen[u] = true
			out = append(out, config.RuleSender{
				Name: u,
				Role: cfg.Desk.RoleOf(u),
				Tags: slices.Clone(cfg.Desk.TagsOf(u)),
			})
			continue
		}
		if seen[from] {
			continue
		}
		seen[from] = true
		if from == "admin" {
			out = append(out, config.RuleSender{Name: from, Role: config.RoleAdmin})
		} else {
			out = append(out, config.RuleSender{Name: from})
		}
	}
	return out
}

// messageSenders collects the raw From actors of a batch of message tickets.
func messageSenders(msgs []domain.Ticket) []string {
	if len(msgs) == 0 {
		return nil
	}
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		if f, err := domain.DecodeFields[domain.MessageFields](m); err == nil && f.From != "" {
			out = append(out, f.From)
		}
	}
	return out
}

// previewSenderActor normalizes `session prompt --sender` into a From actor:
// a bare user name (no ":" and not "admin" or "controller") is treated as a
// Desk user so its desk.access role and tags apply.
func previewSenderActor(sender string) string {
	if sender == "" || sender == "admin" || sender == "controller" || strings.Contains(sender, ":") {
		return sender
	}
	return rpc.DeskActorPrefix + sender
}

// ruleSubject fills the match subject for a turn. Run, workflow and step
// come from the step ticket's fields and its run's; repo from
// meta.github.repo (#183).
func (c *Controller) ruleSubject(ctx context.Context, cfg *config.Config, ts promptTurn) (config.RuleSubject, ruleEvent) {
	p := cfg.Pools[ts.pool]
	s := config.RuleSubject{
		Pool: ts.pool, Agent: ts.agent, Project: ts.project,
		Packs: cfg.PoolPacks(ts.pool), Chat: p.Chat(),
	}
	ev := ruleEvent{Session: ts.session, Pool: ts.pool, Agent: ts.agent, Project: ts.project, Turn: ts.kind}
	if senders := resolveSenders(cfg, ts.senders); len(senders) > 0 {
		s.Senders, ev.Senders = senders, senders
	}
	if ts.session != "" {
		if st, err := c.store.Get(ctx, ts.session); err == nil {
			if f, err := domain.DecodeFields[domain.SessionFields](st); err == nil {
				s.Key, ev.Key = f.Key, f.Key
				if f.Room {
					s.Room, s.RoomKey, s.RoomPrompt, ev.Room = f.DisplayName, f.Key, f.Prompt, f.DisplayName
				} else if f.ParentSession != "" {
					ev.ParentSession = f.ParentSession
					if parent, err := c.store.Get(ctx, f.ParentSession); err == nil {
						if pf, err := domain.DecodeFields[domain.SessionFields](parent); err == nil {
							s.Room, s.RoomKey, s.RoomPrompt, ev.Room = pf.DisplayName, pf.Key, pf.Prompt, pf.DisplayName
						}
					}
				}
			}
		}
	}
	if ts.ticket == nil {
		return s, ev
	}
	t := *ts.ticket
	s.Ticket, s.Labels = true, t.Labels
	ev.Ticket = t.ID
	s.Repo = domain.MetaString(t.Meta, "github", "repo")
	ev.Repo = s.Repo
	if t.Kind == domain.KindStep {
		if f, err := domain.DecodeFields[domain.StepFields](t); err == nil {
			s.Step, ev.Step, ev.Run = f.Step, f.Step, f.Run
			if run, err := c.store.Get(ctx, f.Run); err == nil {
				if rf, err := domain.DecodeFields[domain.RunFields](run); err == nil {
					s.Workflow = rf.Workflow
				}
			}
		}
	}
	return s, ev
}

// assemblePrompt builds the labeled parts of a turn's prompt. body is the
// ticket or messages part. It runs rule commands.
func (c *Controller) assemblePrompt(ctx context.Context, cfg *config.Config, ts promptTurn, body rpc.PromptPart) []rpc.PromptPart {
	subj, ev := c.ruleSubject(ctx, cfg, ts)
	byAt := map[string][]rpc.PromptPart{}
	for _, r := range cfg.PromptRules {
		switch r.At {
		case config.RuleSystem:
			if !ts.system {
				continue
			}
		case config.RuleBefore, config.RuleAfter:
			if !ts.poolPrompt {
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
			if out := c.execRuleCommand(ctx, r, e); out != "" {
				text = strings.TrimSpace(text + "\n\n" + out)
			}
		}
		if r.Memory != nil {
			if out := c.ruleMemory(r, subj); out != "" {
				text = strings.TrimSpace(text + "\n\n" + out)
			}
		}
		if text == "" {
			continue
		}
		byAt[r.At] = append(byAt[r.At], rpc.PromptPart{Source: "rule:" + r.Name, Text: text})
	}
	var parts []rpc.PromptPart
	parts = append(parts, byAt[config.RuleSystem]...)
	parts = append(parts, byAt[config.RuleBefore]...)
	if pp := strings.TrimSpace(cfg.Pools[ts.pool].Prompt); ts.poolPrompt && pp != "" {
		parts = append(parts, rpc.PromptPart{Source: "pool", Text: pp})
	}
	if rp := strings.TrimSpace(subj.RoomPrompt); rp != "" {
		parts = append(parts, rpc.PromptPart{Source: "room", Text: rp})
	}
	parts = append(parts, byAt[config.RuleAfter]...)
	parts = append(parts, byAt[config.RuleTurn]...)
	return append(parts, body)
}

// execRuleCommand runs a rule's hook with ev on stdin and returns its
// trimmed stdout, capped. A failure or timeout returns "" and logs WARN.
func (c *Controller) execRuleCommand(ctx context.Context, r config.PromptRule, ev ruleEvent) string {
	ctx, cancel := context.WithTimeout(ctx, config.Duration(r.Timeout, config.DefaultRuleTimeout))
	defer cancel()
	in, err := json.Marshal(ev)
	if err != nil {
		return ""
	}
	out := &capped{max: config.MaxRuleOutput}
	var stderr strings.Builder
	fn := c.ruleCmd
	if fn == nil {
		fn = c.runRuleCommand
	}
	err = fn(ctx, ev.Pool, r.Command, bytes.NewReader(in), out, &stderr)
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		c.log.WarnContext(ctx, "prompt rule command timed out", "rule", r.Name, "session", ev.Session)
		return ""
	case err != nil:
		c.log.WarnContext(ctx, "prompt rule command failed", "rule", r.Name, "session", ev.Session,
			"err", err, "stderr", clipLog(stderr.String()))
		return ""
	}
	if out.over {
		c.log.WarnContext(ctx, "prompt rule command output truncated", "rule", r.Name, "max_bytes", config.MaxRuleOutput)
	}
	return strings.TrimSpace(strings.ToValidUTF8(out.b.String(), ""))
}

// runRuleCommand inherits the current pool isolation policy, just like the agent.
func (c *Controller) runRuleCommand(ctx context.Context, pool, command string, in io.Reader, out, stderr io.Writer) error {
	cfg := c.config()
	ic := isolatedCommand{Argv: shArgv(command), Pool: pool, Stdin: in, Stdout: out, Stderr: stderr, Name: "rule", Cfg: cfg}
	if !isolates(cfg, pool) {
		ic.Pool, ic.Dir = "", c.root.Dir
	}
	ex, err := c.runIsolated(ctx, ic)
	if err == nil && (ex.ExitCode != 0 || ex.Signal != "") {
		return fmt.Errorf("exit %s", exitText(ex))
	}
	return err
}

// capped keeps the first max bytes written and drops the rest.
type capped struct {
	b    bytes.Buffer
	max  int
	over bool
}

func (w *capped) Write(p []byte) (int, error) {
	if room := w.max - w.b.Len(); room < len(p) {
		w.over = true
		w.b.Write(p[:max(room, 0)])
		return len(p), nil
	}
	return w.b.Write(p)
}

func clipLog(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 500 {
		return s[:500] + "..."
	}
	return s
}

// ruleMemory renders a memory rule for the turn's repo and pool (#266).
// An empty or missing dir adds nothing; files over the cap are cut and
// logged at WARN so `jobshop memory check` finds them.
func (c *Controller) ruleMemory(r config.PromptRule, subj config.RuleSubject) string {
	dir := r.Memory.Dir
	if dir == "" {
		return ""
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(c.root.Dir, dir)
	}
	out, over, err := memory.Render(dir, memory.Scope{Repo: subj.Repo, Pool: subj.Pool}, r.Memory.Cap)
	if err != nil {
		c.log.Warn("prompt rule memory", "rule", r.Name, "dir", dir, "err", err)
		return ""
	}
	for _, f := range over {
		c.log.Warn("memory file over cap, truncated", "rule", r.Name, "file", f.Path, "chars", f.Chars, "cap", r.Memory.Cap)
	}
	return out
}

// recordInjected adds a turn's rule bytes to the injected-bytes metric,
// by status (new, changed, always, unchanged for skipped, removed).
func (c *Controller) recordInjected(pool string, all []rpc.PromptPart) {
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

// Injection dedup (#397): a session that keeps its conversation already
// holds the rule text it was sent. Each runner records a hash per rule
// it injected; a turn sends only rules that are new or changed since,
// and tells the session once about a rule that was removed from config.
// The record is kept in the session's fields, so it survives a controller
// restart and a respawn whose session/load restores the conversation. It
// resets with a new conversation (session/new, a failed load, a replaced
// conversation), so it can only resend more. The pool prompt is deduped
// the same way under poolKey.

func hashText(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:8])
}

// dedupePrompt marks each rule part in parts against sent (rule name -> hash of
// the text last sent) and returns the parts to send and the record after
// sending them. sent is not modified. Skipped parts are kept in all with
// status unchanged, for `session prompt`.
func dedupePrompt(cfg *config.Config, sent map[string]string, parts []rpc.PromptPart) (send, all []rpc.PromptPart, next map[string]string) {
	mode := map[string]string{}
	for _, r := range cfg.PromptRules {
		mode[r.Name] = r.Inject
	}
	next = make(map[string]string, len(sent))
	maps.Copy(next, sent)
	var removed []rpc.PromptPart
	for _, name := range slices.Sorted(maps.Keys(sent)) {
		if _, ok := mode[name]; !ok && name != poolKey && name != roomKey {
			removed = append(removed, rpc.PromptPart{
				Source: "removed:" + name, Status: injectRemoved,
				Text: fmt.Sprintf("Prompt rule %q no longer applies.", name),
			})
			delete(next, name)
		}
	}
	// Removal notices go just before the body.
	for i, p := range parts {
		if i == len(parts)-1 {
			send = append(send, removed...)
			all = append(all, removed...)
		}
		name, ok := strings.CutPrefix(p.Source, "rule:")
		switch p.Source {
		case "pool":
			name, ok = poolKey, true
		case "room":
			name, ok = roomKey, true
		}
		if !ok {
			send = append(send, p)
			all = append(all, p)
			continue
		}
		h := hashText(p.Text)
		prev, had := sent[name]
		switch {
		case mode[name] == config.InjectAlways:
			p.Status = injectAlways
		case !had:
			p.Status = injectNew
		case prev == h || mode[name] == config.InjectOnce:
			p.Status = injectUnchanged
		default:
			p.Status = injectChanged
			if name == poolKey {
				p.Text = "Updated pool instructions:\n\n" + p.Text
			} else {
				p.Text = fmt.Sprintf("Updated prompt rule %q:\n\n%s", name, p.Text)
			}
		}
		all = append(all, p)
		if p.Status == injectUnchanged {
			continue
		}
		if mode[name] != config.InjectOnce || !had {
			next[name] = h
		}
		send = append(send, p)
	}
	return send, all, next
}

// joinParts is the prompt text sent to the agent.
func joinParts(parts []rpc.PromptPart) string {
	s := make([]string, 0, len(parts))
	for _, p := range parts {
		if p.Text != "" {
			s = append(s, p.Text)
		}
	}
	return strings.Join(s, "\n\n")
}

// ruleNames lists the rules among parts, for the prompt's _meta.
func ruleNames(parts []rpc.PromptPart) []string {
	var out []string
	for _, p := range parts {
		if n, ok := strings.CutPrefix(p.Source, "rule:"); ok {
			out = append(out, n)
		}
	}
	return out
}

// renderParts is `session prompt` output: each part under a label, with
// its injection status; a skipped part shows no text.
func renderParts(parts []rpc.PromptPart) string {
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

// changesPrompt is the ticket prompt section for an open change request.
func changesPrompt(t domain.Ticket) string {
	if t.Kind != domain.KindStep {
		return ""
	}
	f, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil || f.Changes == nil {
		return ""
	}
	ch := f.Changes
	return fmt.Sprintf("# Changes requested\n\nStep %s (%s) reviewed your earlier result and requested changes (review round %d of %d). "+
		"Address every finding below on the same branch or PR, then close this step as usual: %s reviews it again.\n\n%s\n\n",
		ch.Step, ch.Ticket, ch.Round, ch.Max, ch.Step, ch.Findings)
}

// ticketPromptText combines the pool prompt with the ticket, its review findings and recent history.
func ticketPromptText(poolPrompt string, t domain.Ticket, comments []domain.Comment) string {
	var b strings.Builder
	if p := poolPrompt; p != "" {
		b.WriteString(strings.TrimSpace(p))
		b.WriteString("\n\n")
	}
	fmt.Fprintf(&b, "You have claimed Jobshop ticket %s.\n\n# %s\n\n", t.ID, t.Title)
	if t.Body != "" {
		b.WriteString(t.Body)
		b.WriteString("\n\n")
	}
	// Provenance from request to change, for reviews that trace who asked.
	if u := domain.RequesterOf(t.Meta); u != "" {
		fmt.Fprintf(&b, "Requested by %s. End each commit message you write for this ticket, and the description of any pull request you open, with the trailer `Requested-by: %s`.\n\n", u, u)
	}
	// A reviewer's findings (JOB-98) go in the prompt itself, not only in
	// a comment on the reviewer's ticket.
	b.WriteString(changesPrompt(t))
	if len(comments) > 0 {
		b.WriteString("# Recent comments\n\n")
		for _, c := range comments[max(0, len(comments)-promptComments):] {
			body := c.Body
			if len(body) > promptCommentSize {
				body = strings.ToValidUTF8(body[:promptCommentSize], "") + " [truncated]"
			}
			fmt.Fprintf(&b, "[%s] %s:\n%s\n\n", c.CreatedAt.UTC().Format(time.RFC3339), c.Author, body)
		}
		b.WriteString("If the latest comment is a refinery finding, address it, push, and hand the ticket back to refinery.\n\n")
	}
	b.WriteString(`The jobshop CLI is on your PATH and acts as your session; with no id it uses your current ticket.
- jobshop ticket show                       ticket details, comments and history
- jobshop comment "<text>"                  record progress or findings
- jobshop close                             when the work is done (-r failed if it cannot be done)
- jobshop release -r "<why>"                hand the ticket back without finishing it
- jobshop release --until <2h|RFC3339> -r "<why>"   not workable yet; deferred, not a failure
- jobshop wait add <cond>... --any --resume -r "<why>"   park until outside state holds (CI: github.checks); not a failure
- jobshop ticket create "<title>" -b "<body>"   file follow-up work
Close, release or set a wait before you end your turn. Ending a turn while
you hold it releases it, and a repeat counts as a failed attempt. To wait
on CI, use ` + "`jobshop wait add 'github.checks:...'`" + ` and end the turn: it
resumes here when CI finishes (#555). For a short wait with no condition
(a rebase), stay in the turn: a background task's wake does not start a
new turn here. For a timed wait, ` + "`jobshop release --until <duration>`" + `.
Never release, hand off or end the turn while your own background
commands (tests, lint, builds) still run: a released session may be
ended and its process tree and worktree removed. Wait for them in the
turn, and push work-in-progress commits before any release (release
refuses with unpushed commits unless --force).`)
	return b.String()
}

// unclosedReminder is the prompt after a turn ends holding tickets. The
// sessions in #301 ended turns "waiting for the wake" of a backgrounded
// command; no wake prompt reaches an ACP session, so say so.
func unclosedReminder(held string) string {
	return "You still hold " + held + " and your turn ended. Nothing will wake you: " +
		"a background task's wake or notification does not start a new turn in this session, " +
		"and the next time a turn ends holding the ticket it is released and the session ends. " +
		"Do one of these now, in this turn: run `jobshop close` if the work is done; " +
		"keep waiting in the foreground with short commands (`sleep 60; gh pr checks <n>`) until it finishes; " +
		"or `jobshop release --until <duration> -r \"<what you wait for>\"` for a long wait; " +
		"or `jobshop release -r \"<why>\"` if you cannot finish it."
}

// clipSummary keeps s within n bytes: its header line and its newest
// text, since the indexed summary is larger than a prompt seed.
func clipSummary(s string, n int) string {
	if len(s) <= n {
		return s
	}
	const gap = "\n\n[... earlier items omitted ...]\n\n"
	head, _, _ := strings.Cut(s, "\n")
	keep := max(n-len(head)-len(gap), 0)
	tail := s[len(s)-keep:]
	for len(tail) > 0 && !utf8.RuneStart(tail[0]) {
		tail = tail[1:]
	}
	return head + gap + tail
}
