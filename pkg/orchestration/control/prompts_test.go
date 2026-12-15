package control_test

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestImprovementSession (#249): a send keyed improve:<slug> starts a
// session in a worktree of the checkout whose first turn carries the
// improvement rule; a matrix thread does not get it; the push hook denies
// master and allows a branch. Uses a fixture pack, not packs/operator.
func TestImprovementSession(t *testing.T) {
	root, start := poolRoot(t, "1m")
	repo := filepath.Join(root.Dir, "repo")
	for _, args := range [][]string{
		{"init", "-q", "-b", "master", repo},
		{"-C", repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "init"},
		{"-C", repo, "update-ref", "refs/remotes/origin/master", "HEAD"},
	} {
		out, err := exec.Command("git", args...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	// A fixture shaped like packs/operator (JOB-2): a chat pool, an
	// after rule for improve:* keys and a push hook denying master.
	pack := filepath.Join(root.Dir, "oppack")
	for name, body := range map[string]string{
		"pack.cue": `packs: operator: {
  path: "oppack"
  prefix: ""
  let V = vars
  vars: {agent: "fake", checkout: "$CHECKOUT"}
  pools: operator: {
    type: "chat"
    agent: V.agent
    repo: V.checkout
    ref: "origin/master"
    max_sessions: 0
    idle_timeout: "12h"
    prompt: "You are the operator's chat assistant."
  }
  prompt_rules: [{
    name: "operator-improve"
    file: "improve.md"
    at: "after"
    match: {pools: ["operator"], keys: ["improve:*"]}
  }]
  hooks: [{
    on: "action"
    actions: ["push"]
    pools: ["operator"]
    command: """
      ev=$(cat)
      if ! printf '%s' "$ev" | grep -q '"target":"[^"]'; then
        echo '{"decision":"deny","reason":"name the branch"}'
      elif printf '%s' "$ev" | grep -Eq '"target":"([^"]*[:/])?(master|main)"'; then
        echo '{"decision":"deny","reason":"never push to master"}'
      fi
      """
  }]
}
`,
		"improve.md": "This is an improvement session. Run jobshop guard push --target <branch>.\n",
	} {
		require.NoError(t, os.MkdirAll(pack, 0o700))
		path := filepath.Join(pack, name)
		if name == "pack.cue" {
			path = filepath.Join(root.Dir, name)
		}
		testutil.WriteText(t, path, strings.ReplaceAll(body, "$CHECKOUT", repo))
	}
	cfg := fmt.Sprintf("pack: pack.cue\nprojects:\n  js: {}\nagents:\n  fake:\n    command: %q\n    args: [fake-agent]\n", os.Args[0])
	controltest.WriteConfig(t, root, cfg)
	stop := start()
	defer stop()
	ctx := t.Context()
	admin := dial(t, root.AdminSocket())

	send := func(key string) rpc.SessionSendResult {
		var res rpc.SessionSendResult
		require.NoError(t, admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{Pool: "operator", Key: key, Text: "fix the dev prompt"}, &res))
		return res
	}
	firstPrompt := func(session string) string {
		path := filepath.Join(root.SessionDir(session), "work", "prompts")
		var p string
		require.Eventually(t, func() bool {
			b, err := os.ReadFile(path)
			if err != nil {
				return false
			}
			line, _, _ := strings.Cut(string(b), "\n")
			return json.Unmarshal([]byte(line), &p) == nil
		}, dialWait, 50*time.Millisecond, "the agent ran in the session worktree")
		return p
	}

	imp := send("improve:dev-prompt")
	p := firstPrompt(imp.Session)
	assert.Contains(t, p, "This is an improvement session")
	assert.Contains(t, p, "jobshop guard push --target")
	assert.Less(t, strings.Index(p, "operator's chat assistant"), strings.Index(p, "This is an improvement session"), "after the pool prompt")
	out, err := exec.Command("git", "-C", filepath.Join(root.SessionDir(imp.Session), "work"), "rev-parse", "--show-toplevel", "--git-common-dir").CombinedOutput()
	require.NoError(t, err, string(out))
	assert.Contains(t, string(out), filepath.Join(repo, ".git"), "a worktree of the checkout")

	chat := send("matrix:!room:thread")
	assert.NotContains(t, firstPrompt(chat.Session), "This is an improvement session")

	s := dial(t, filepath.Join(root.SessionDir(imp.Session), "cli.sock"))
	guard := func(target string) rpc.GuardResult {
		var r rpc.GuardResult
		require.NoError(t, s.Call(ctx, rpc.MethodGuard, rpc.GuardParams{Action: "push", Target: target}, &r))
		return r
	}
	for _, target := range []string{"master", "origin/master", "HEAD:master", "refs/heads/main", ""} {
		r := guard(target)
		assert.Equal(t, domain.GuardDeny, r.Decision, "push %q", target)
		assert.NotEmpty(t, r.Reason)
	}
	assert.Equal(t, domain.GuardAllow, guard("issue-249").Decision)
	assert.Equal(t, domain.GuardAllow, guard("fix-master-red").Decision, "a branch merely naming master")
}

// setRules rewrites the root's prompt_rules section.
func setRules(t *testing.T, root config.Root, base []byte, rules string) {
	t.Helper()
	testutil.WriteFile(t, root.Config(), append(append([]byte{}, base...), []byte("prompt_rules:\n"+rules)...), 0o600)
}

// TestPromptRules runs a dev session with a global system rule, a dev-only
// turn rule and a plan-only rule: the ticket prompt carries the matching
// ones in order and journals their names; the pool prompt and unchanged
// rules go out once per conversation, across a controller restart and a
// respawn that reloads the conversation; a failed reload (new
// conversation) sends them again; a reload that removes a rule drops it.
func TestPromptRules(t *testing.T) {
	root, start := poolRootReal(t, "1m")
	base, err := os.ReadFile(root.Config())
	require.NoError(t, err)
	base = []byte(strings.Replace(string(base), "    max_sessions: 1\n", "    max_sessions: 1\n    prompt: POOL-DEV\n", 1))
	setRules(t, root, base, `  - {name: global, text: "never push to master", at: system}
  - {name: dev-only, text: DEV-RULE, match: {pools: [dev]}}
  - {name: plan-only, text: PLAN-RULE, match: {pools: [plan]}}
  - {name: hook, command: "echo HOOK-$(cat | tr -dc a-z | head -c 0)OK"}
`)
	stop := start()
	defer func() { stop() }()
	admin := dial(t, root.AdminSocket())
	show := func(id string) domain.Ticket { return getTicket(t, admin, id).Ticket }
	prompts := func() []string {
		b, _ := os.ReadFile(filepath.Join(root.Dir, "prompts"))
		var out []string
		for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			var s string
			if json.Unmarshal([]byte(l), &s) == nil {
				out = append(out, s)
			}
		}
		return out
	}
	runTicket := func(title string) {
		t.Helper()
		tk := createTicket(t, admin, rpc.CreateParams{Title: title, Pool: "dev"})
		passEventually(t, root.Dir, func() bool { return show(tk.ID).Status == domain.StatusClosed }, "condition not met after supervisor passes")
	}

	runTicket("first")
	p := prompts()
	require.Len(t, p, 1)
	assert.True(t, strings.HasPrefix(p[0], "never push to master\n\nPOOL-DEV\n\nDEV-RULE\n\nHOOK-OK\n\nYou have claimed"), p[0])
	assert.NotContains(t, p[0], "PLAN-RULE")

	runTicket("second")
	p = prompts()
	require.Len(t, p, 2)
	assert.True(t, strings.HasPrefix(p[1], "You have claimed"), "pool prompt and unchanged rules not resent: %s", p[1])

	sessions := openSessions(t, admin)
	require.Len(t, sessions, 1)
	id := sessions[0].ID
	sdir := root.SessionDir(id)

	// The host journal records which rules each prompt carried.
	frames, _, err := host.ReadJournal(filepath.Join(sdir, host.JournalFile), 0)
	require.NoError(t, err)
	var applied [][]string
	for _, f := range frames {
		var m struct {
			Method string `json:"method"`
			Params struct {
				Meta map[string]any `json:"_meta"`
			} `json:"params"`
		}
		if f.From != "controller" || json.Unmarshal(f.Msg, &m) != nil || m.Method != "session/prompt" {
			continue
		}
		var names []string
		rules, _ := m.Params.Meta["jobshop/rules"].([]any)
		for _, r := range rules {
			names = append(names, r.(string))
		}
		applied = append(applied, names)
	}
	assert.Equal(t, [][]string{{"global", "dev-only", "hook"}, nil}, applied, "unchanged rules are not resent (#397)")

	// session prompt: the next ready ticket, labeled, nothing claimed.
	writeMarker(t, root, "block")
	var next domain.Ticket
	stop()
	stop = start()
	admin = dial(t, root.AdminSocket())
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "third", Pool: "dev"}, &next))
	var pr rpc.SessionPromptResult
	// Right after the restart the session can briefly show neither a held
	// nor a ready ticket (a message turn); wait for the ticket turn (#230).
	passEventually(t, root.Dir, func() bool {
		pr = rpc.SessionPromptResult{}
		return admin.Call(t.Context(), rpc.MethodSessionPrompt, rpc.SessionPromptParams{ID: id}, &pr) == nil && pr.Turn == "ticket"
	}, "ticket turn after restart")
	assert.Equal(t, next.ID, pr.Ticket)
	var srcs []string
	for _, part := range pr.Parts {
		srcs = append(srcs, part.Source)
	}
	assert.Equal(t, []string{"pool", "rule:dev-only", "rule:hook", "ticket"}, srcs)
	// The record of what the conversation holds is in the session's
	// fields, so the restarted controller does not resend it.
	assert.Empty(t, pr.Rules)
	assert.Contains(t, pr.Text, "=== pool (unchanged, not sent) ===\n")
	assert.Contains(t, pr.Text, "=== rule:dev-only (unchanged, not sent) ===\n")
	assert.Contains(t, pr.Text, "=== ticket ===\nYou have claimed Jobshop ticket "+next.ID)
	sess := dial(t, filepath.Join(sdir, "cli.sock"))
	assert.ErrorIs(t, sess.Call(t.Context(), rpc.MethodSessionPrompt, rpc.SessionPromptParams{ID: id}, nil), rpc.ErrForbidden)

	// Respawn whose session/load fails: a new conversation gets everything
	// again. (A load that works keeps the record: see the turn above.)
	writeMarker(t, root, "loadfail")
	pid := hostPidOf(t, sdir)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: id, Now: true}, nil))
	passEventually(t, root.Dir, func() bool {
		p := hostPidOf(t, sdir)
		return p != 0 && p != pid && hostRunning(sdir)
	}, "condition not met after supervisor passes")
	writeMarker(t, root, "go")
	passEventually(t, root.Dir, func() bool { return show(next.ID).Status == domain.StatusClosed }, "condition not met after supervisor passes")
	p = prompts()
	last := p[len(p)-1]
	assert.Contains(t, last, next.ID)
	assert.Contains(t, last, "never push to master", "system rule in a new conversation")
	assert.Contains(t, last, "POOL-DEV", "pool prompt in a new conversation")
	require.NoError(t, os.Remove(filepath.Join(root.Dir, "loadfail")))

	// Reload without dev-only: the next turn no longer has it.
	require.NoError(t, os.Remove(filepath.Join(root.Dir, "block")))
	setRules(t, root, base, "  - {name: global, text: \"never push to master\", at: system}\n")
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReload, struct{}{}, nil))
	runTicket("fourth")
	p = prompts()
	last = p[len(p)-1]
	assert.NotContains(t, last, "DEV-RULE")
	assert.NotContains(t, last, "HOOK-OK")
	assert.True(t, strings.HasPrefix(last, "Prompt rule \"dev-only\" no longer applies.\n\n"+
		"Prompt rule \"hook\" no longer applies.\n\nYou have claimed"), last)

	// config show lists the rules.
	var cs rpc.ConfigShowResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodConfigShow, struct{}{}, &cs))
	rules, _ := cs.Config["prompt_rules"].([]any)
	require.Len(t, rules, 1)
	assert.Equal(t, "global", rules[0].(map[string]any)["name"])
	assert.Equal(t, []string{root.Config()}, cs.Sources["prompt_rules.global"])
}
