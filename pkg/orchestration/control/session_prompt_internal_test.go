package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func partSources(parts []rpc.PromptPart) []string {
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = p.Source
	}
	return out
}

func TestAssembleOrder(t *testing.T) {
	t.Parallel()
	c, _ := rulesController(t, rulesBase)
	ctx := t.Context()
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`)})
	step := domain.Ticket{ID: "js-s1", Kind: domain.KindStep, Pool: "dev", ParentID: run.ID, Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"implement"}`)}
	cfg := *c.config()
	cfg.PromptRules = []config.PromptRule{
		{Name: "t1", Text: "T1", At: config.RuleTurn},
		{Name: "sys", Text: "SYS", At: config.RuleSystem},
		{Name: "aft", Text: "AFT", At: config.RuleAfter},
		{Name: "bef", Text: "BEF", At: config.RuleBefore},
		{Name: "t2", Text: "T2", At: config.RuleTurn, Match: config.RuleMatch{Pools: []string{"dev"}}},
		{Name: "impl", Text: "IMPL", At: config.RuleTurn, Match: config.RuleMatch{Steps: []string{"implement"}, Workflows: []string{"pr-*"}}},
		{Name: "chatonly", Text: "CHAT", At: config.RuleTurn, Match: config.RuleMatch{Chat: new(true)}},
	}
	body := rpc.PromptPart{Source: "ticket", Text: "BODY"}

	first := c.assemblePrompt(ctx, &cfg, promptTurn{pool: "dev", kind: turnTicket, ticket: &step, system: true, poolPrompt: true}, body)
	assert.Equal(t, []string{"rule:sys", "rule:bef", "pool", "rule:aft", "rule:t1", "rule:t2", "rule:impl", "ticket"}, partSources(first))
	assert.Equal(t, "SYS\n\nBEF\n\nPOOL-DEV\n\nAFT\n\nT1\n\nT2\n\nIMPL\n\nBODY", joinParts(first))

	later := c.assemblePrompt(ctx, &cfg, promptTurn{pool: "dev", kind: turnTicket, ticket: &step, poolPrompt: true}, body)
	assert.NotContains(t, partSources(later), "rule:sys", "system rules once per host")

	plan := c.assemblePrompt(ctx, &cfg, promptTurn{pool: "plan", kind: turnTicket, ticket: &step, poolPrompt: true}, body)
	assert.Equal(t, []string{"rule:bef", "pool", "rule:aft", "rule:t1", "rule:impl", "ticket"}, partSources(plan), "t2 is dev only")

	msg := c.assemblePrompt(ctx, &cfg, promptTurn{pool: "chat", kind: turnMessage}, rpc.PromptPart{Source: "messages", Text: "M"})
	assert.Equal(t, []string{"rule:t1", "rule:chatonly", "messages"}, partSources(msg))
	firstMsg := c.assemblePrompt(ctx, &cfg, promptTurn{pool: "chat", kind: turnMessage, system: true, poolPrompt: true}, rpc.PromptPart{Source: "messages", Text: "M"})
	assert.Equal(t, []string{"rule:sys", "rule:bef", "pool", "rule:aft", "rule:t1", "rule:chatonly", "messages"}, partSources(firstMsg))
	assert.Equal(t, []string{"sys", "bef", "aft", "t1", "chatonly"}, ruleNames(firstMsg))
}

func TestRuleCommand(t *testing.T) {
	t.Parallel()
	c, logs := rulesController(t, rulesBase)
	var gotEv ruleEvent
	cfg := *c.config()
	cfg.PromptRules = []config.PromptRule{
		{Name: "echo", Text: "STATIC", At: config.RuleTurn, Command: "echo"},
		{Name: "fails", At: config.RuleTurn, Command: "fails"},
		{Name: "slow", At: config.RuleTurn, Command: "slow", Timeout: "1ms"},
		{Name: "big", At: config.RuleTurn, Command: "big"},
	}
	c.ruleCmd = func(ctx context.Context, _ string, cmd string, stdin io.Reader, stdout, _ io.Writer) error {
		switch cmd {
		case "echo":
			b, err := io.ReadAll(stdin)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(b, &gotEv))
			_, _ = io.WriteString(stdout, "HOOK-OUT\n")
			return nil
		case "fails":
			_, _ = io.WriteString(stdout, "partial")
			return errors.New("exit status 3")
		case "slow":
			<-ctx.Done()
			return ctx.Err()
		case "big":
			_, _ = io.WriteString(stdout, strings.Repeat("x", config.MaxRuleOutput+100))
			return nil
		default:
			return errors.New("unexpected command")
		}
	}
	tk := domain.Ticket{
		ID: "js-1", Project: "js", Kind: domain.KindTask, Title: "x", Pool: "dev",
		Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":205}}`),
	}
	parts := c.assemblePrompt(t.Context(), &cfg, promptTurn{session: "js-s", pool: "dev", agent: "fake", project: "js", kind: turnTicket, ticket: &tk}, rpc.PromptPart{Source: "ticket"})
	assert.Equal(t, []string{"rule:echo", "rule:big", "ticket"}, partSources(parts))
	assert.Equal(t, "STATIC\n\nHOOK-OUT", parts[0].Text)
	assert.Len(t, parts[1].Text, config.MaxRuleOutput)
	assert.Equal(t, ruleEvent{
		Rule: "echo", At: config.RuleTurn, Session: "js-s", Pool: "dev", Agent: "fake", Project: "js",
		Turn: turnTicket, Ticket: tk.ID, Repo: "gfx-labs/jobshop",
	}, gotEv)

	out := logs.String()
	assert.Contains(t, out, `msg="prompt rule command failed" rule=fails`)
	assert.Contains(t, out, `msg="prompt rule command timed out" rule=slow`)
	assert.Contains(t, out, `msg="prompt rule command output truncated" rule=big`)
}

func TestSenderPromptRules(t *testing.T) {
	t.Parallel()
	c, _ := rulesController(t, rulesBase)
	cfg := *c.config()
	cfg.Desk.Access = &config.DeskAccess{
		Users: map[string]string{"alice@x": config.RoleAdmin, "bob@x": config.RoleOperator},
		Tags:  map[string][]string{"alice@x": {"platform", "retail"}, "bob@x": {"retail"}},
	}
	var gotEv ruleEvent
	c.ruleCmd = func(_ context.Context, _, _ string, stdin io.Reader, stdout, _ io.Writer) error {
		b, err := io.ReadAll(stdin)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(b, &gotEv))
		_, _ = io.WriteString(stdout, "CMD")
		return nil
	}
	cfg.PromptRules = []config.PromptRule{
		{Name: "retail", Text: "RETAIL", At: config.RuleTurn, Match: config.RuleMatch{Tags: []string{"retail"}}},
		{Name: "retail-op", Text: "RETAIL-OP", At: config.RuleTurn, Match: config.RuleMatch{Roles: []string{config.RoleOperator}, Tags: []string{"retail"}}},
		{Name: "admin-only", Text: "ADMIN", At: config.RuleTurn, Match: config.RuleMatch{Roles: []string{config.RoleAdmin}}},
		{Name: "bob", Text: "BOB", At: config.RuleTurn, Match: config.RuleMatch{Senders: []string{"bob@x"}}},
		{Name: "cmd", At: config.RuleTurn, Command: "hook", Match: config.RuleMatch{Chat: new(true)}},
	}
	body := rpc.PromptPart{Source: "messages", Text: "M"}

	bob := c.assemblePrompt(t.Context(), &cfg, promptTurn{pool: "chat", kind: turnMessage, senders: []string{"desk:bob@x", "desk:bob@x"}}, body)
	assert.Equal(t, []string{"rule:retail", "rule:retail-op", "rule:bob", "rule:cmd", "messages"}, partSources(bob))
	assert.Equal(t, []config.RuleSender{{Name: "bob@x", Role: config.RoleOperator, Tags: []string{"retail"}}}, gotEv.Senders)

	alice := c.assemblePrompt(t.Context(), &cfg, promptTurn{pool: "chat", kind: turnMessage, senders: []string{"desk:alice@x"}}, body)
	assert.Equal(t, []string{"rule:retail", "rule:admin-only", "rule:cmd", "messages"}, partSources(alice))

	localAdmin := c.assemblePrompt(t.Context(), &cfg, promptTurn{pool: "chat", kind: turnMessage, senders: []string{"admin"}}, body)
	assert.Equal(t, []string{"rule:admin-only", "rule:cmd", "messages"}, partSources(localAdmin))

	ctrl := c.assemblePrompt(t.Context(), &cfg, promptTurn{pool: "chat", kind: turnMessage, senders: []string{"controller"}}, body)
	assert.Equal(t, []string{"rule:cmd", "messages"}, partSources(ctrl), "controller has no Desk role or tags")
}

func TestRuleMemory(t *testing.T) {
	t.Parallel()
	mem := t.TempDir()
	for p, s := range map[string]string{
		"memory/global.md":                 "GLOBAL-MEM",
		"memory/repo/gfx-labs__jobshop.md": "REPO-MEM",
		"memory/pool/dev.md":               "DEV-MEM " + strings.Repeat("x", 50),
		"skills/logs/SKILL.md":             "---\nname: logs\ndescription: Read host logs\n---\n",
	} {
		require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(mem, p)), 0o755))
		testutil.WriteText(t, filepath.Join(mem, p), s)
	}
	c, logs := rulesController(t, rulesBase)
	cfg := *c.config()
	cfg.PromptRules = []config.PromptRule{
		{Name: "mem", At: config.RuleSystem, Memory: &config.RuleMemory{Dir: mem, Cap: 20}},
		{Name: "none", At: config.RuleSystem, Memory: &config.RuleMemory{}},
		{Name: "gone", At: config.RuleSystem, Memory: &config.RuleMemory{Dir: filepath.Join(mem, "absent")}},
	}
	tk := domain.Ticket{ID: "js-1", Project: "js", Kind: domain.KindTask, Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":266}}`)}

	parts := c.assemblePrompt(t.Context(), &cfg, promptTurn{pool: "dev", kind: turnTicket, ticket: &tk, system: true}, rpc.PromptPart{Source: "ticket"})
	assert.Equal(t, []string{"rule:mem", "ticket"}, partSources(parts))
	for _, s := range []string{"GLOBAL-MEM", "REPO-MEM", "DEV-MEM xxxxxxxxxxxx\n", "- logs: Read host logs (" + filepath.Join(mem, "skills/logs/SKILL.md") + ")"} {
		assert.Contains(t, parts[0].Text, s)
	}
	assert.NotContains(t, parts[0].Text, strings.Repeat("x", 13))
	assert.Contains(t, logs.String(), `msg="memory file over cap, truncated" rule=mem file=memory/pool/dev.md chars=58`)

	plan := c.assemblePrompt(t.Context(), &cfg, promptTurn{pool: "plan", kind: turnMessage, system: true}, rpc.PromptPart{Source: "messages"})
	assert.Contains(t, plan[0].Text, "GLOBAL-MEM")
	assert.NotContains(t, plan[0].Text, "REPO-MEM")
	assert.NotContains(t, plan[0].Text, "DEV-MEM")

	later := c.assemblePrompt(t.Context(), &cfg, promptTurn{pool: "dev", kind: turnTicket, ticket: &tk}, rpc.PromptPart{Source: "ticket"})
	assert.Equal(t, []string{"ticket"}, partSources(later))
}

// TestDedupeTurns: a resumed session over three turns with one rule
// unchanged, one edited and one removed gets the exact text below each
// turn; a reset (context loss) sends everything again; inject once and
// always (#397).
func TestDedupeTurns(t *testing.T) {
	t.Parallel()
	rules := func(extra string) string {
		return `projects:
  js: {}
agents:
  fake: {command: x}
pools:
  chat: {agent: fake, dir: /tmp, type: chat}
` + "prompt_rules:\n  - {name: keep, text: KEEP}\n" + extra
	}
	c, _ := rulesController(t, rules("  - {name: edit, text: EDIT-1}\n  - {name: gone, text: GONE}\n"+
		"  - {name: once, text: ONCE-1, inject: once}\n  - {name: every, text: EVERY, inject: always}\n"))
	ctx := t.Context()
	ts := promptTurn{pool: "chat", kind: turnMessage}
	body := rpc.PromptPart{Source: "messages", Text: "M"}
	r := &runner{c: c, pool: "chat", log: c.log}

	turn := func() string { return r.useParts(c.assemblePrompt(ctx, c.config(), ts, body)) }

	assert.Equal(t, "KEEP\n\nEDIT-1\n\nGONE\n\nONCE-1\n\nEVERY\n\nM", turn())

	setConfig(t, c, rules("  - {name: edit, text: EDIT-2}\n"+
		"  - {name: once, text: ONCE-2, inject: once}\n  - {name: every, text: EVERY, inject: always}\n"))
	assert.Equal(t, "Updated prompt rule \"edit\":\n\nEDIT-2\n\nEVERY\n\n"+
		"Prompt rule \"gone\" no longer applies.\n\nM", turn())
	assert.Equal(t, []string{"edit", "every"}, r.turnRules)

	assert.Equal(t, "EVERY\n\nM", turn(), "nothing changed: only the always rule")

	r.resetInjected()
	assert.Equal(t, "KEEP\n\nEDIT-2\n\nONCE-2\n\nEVERY\n\nM", turn(), "after context loss everything again")

	// session prompt shows the skipped parts with their status.
	_, all, _ := dedupePrompt(c.config(), r.injected, c.assemblePrompt(ctx, c.config(), ts, body))
	assert.Equal(t, "=== rule:keep (unchanged, not sent) ===\n\n=== rule:edit (unchanged, not sent) ===\n\n"+
		"=== rule:once (unchanged, not sent) ===\n\n=== rule:every (always) ===\nEVERY\n\n=== messages ===\nM\n", renderParts(all))
}

func TestTicketPromptComments(t *testing.T) {
	t.Parallel()
	tk := domain.Ticket{ID: "js-1", Title: "Resolve #70", Body: "the body"}
	plain := ticketPromptText("pool prompt", tk, nil)
	assert.NotContains(t, plain, "# Recent comments")
	assert.Equal(t, plain, ticketPromptText("pool prompt", tk, []domain.Comment{}))

	at := time.Date(2026, 11, 1, 20, 0, 0, 0, time.UTC)
	var cs []domain.Comment
	for i, b := range []string{"first", "second", "third", "fourth", strings.Repeat("x", 3000)} {
		cs = append(cs, domain.Comment{Author: "js-s", Body: b, CreatedAt: at.Add(time.Duration(i) * time.Minute)})
	}
	p := ticketPromptText("pool prompt", tk, cs)
	head, _, ok := strings.Cut(plain, "The jobshop CLI")
	assert.True(t, ok)
	assert.True(t, strings.HasPrefix(p, head), "body before comments")
	assert.Contains(t, p, "# Recent comments")
	assert.NotContains(t, p, "first", "only the last 3")
	assert.NotContains(t, p, "second")
	assert.Contains(t, p, "[2026-11-01T20:02:00Z] js-s:\nthird")
	assert.Contains(t, p, strings.Repeat("x", 2000)+" [truncated]")
	assert.NotContains(t, p, strings.Repeat("x", 2001))
	assert.Contains(t, p, "refinery finding")
	assert.Less(t, strings.Index(p, "# Recent comments"), strings.Index(p, "The jobshop CLI"))
}

// TestClipSummary keeps the header and the newest text within the bound.
func TestClipSummary(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "short", clipSummary("short", 100))
	s := "Header\n" + strings.Repeat("old ", 100) + "newest"
	got := clipSummary(s, 80)
	assert.LessOrEqual(t, len(got), 80)
	assert.True(t, strings.HasPrefix(got, "Header\n"))
	assert.True(t, strings.HasSuffix(got, "newest"))
}

// TestUnclosedTurnFirstReleaseNoFailure (#241): the first turn that ends
// holding a step releases it deferred without counting a failure; a
// second unclosed release of the same step counts one.
func TestUnclosedTurnFirstReleaseNoFailure(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	sess := fakeAgentSession(t, c)
	step := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "implement", Pool: "dev",
		Fields: json.RawMessage(`{"run":"x","step":"implement","retries":3}`),
	})
	r := &runner{c: c, id: sess.ID, log: c.log}
	failures := func() int {
		got := mustGet(t, c, step.ID)
		f, err := domain.DecodeFields[domain.StepFields](got)
		require.NoError(t, err)
		return f.Failures
	}
	turn := func() domain.Ticket {
		_, err := c.store.Update(ctx, "controller", step.ID, store.Update{DeferUntil: &time.Time{}})
		require.NoError(t, err)
		mustClaim(t, c, step.ID, sess.ID)
		// ticketID "" skips the reminder turn (no agent connection here).
		r.afterTurn(ctx, nil, "")
		return mustGet(t, c, step.ID)
	}

	got := turn()
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.After(c.now()), "deferred")
	assert.Equal(t, 0, failures(), "first unclosed turn is not a failure")

	got = turn()
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.After(c.now()), "deferred")
	assert.Equal(t, 1, failures(), "a repeat counts")
}

// reopenAgent answers session/load and session/new as a test says. The
// other acp.Agent methods are nil: Reopen sends nothing else.
type reopenAgent struct {
	acp.Agent
	load func() (acp.LoadSessionResponse, error)
}

func (a reopenAgent) LoadSession(context.Context, acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	return a.load()
}

func (reopenAgent) NewSession(context.Context, acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	return acp.NewSessionResponse{SessionId: "new1", ConfigOptions: configOpts(1)}, nil
}

// reopenConn connects a client to ag over pipes. The returned func closes
// both ends, as a host that died mid-call would.
func reopenConn(ag acp.Agent) (*acp.ClientSideConnection, func()) {
	cr, aw := io.Pipe() // agent -> client
	ar, cw := io.Pipe() // client -> agent
	acp.NewAgentSideConnection(ag, aw, ar)
	conn := acp.NewClientSideConnection(nopClient{}, cw, cr)
	return conn, func() { _ = aw.Close(); _ = cw.Close() }
}

type nopClient struct{ acp.Client }

var capable = json.RawMessage(`{"agentCapabilities":{"loadSession":true}}`)

// TestReopenCallerErrors: an agent's JSON-RPC error on session/load is a
// refusal (fall back to a new conversation, OnRefused called); a cancelled
// context is a transport error with no fallback (#1271).
func TestReopenCallerErrors(t *testing.T) {
	t.Parallel()
	opts := func(refused *error, fellBack *bool) host.ReopenOptions {
		return host.ReopenOptions{
			Initialize: capable, SessionID: "old1", Cwd: "/w", Journal: "/nonexistent",
			OnRefused:  func(err error) { *refused = err },
			OnFallback: func() { *fellBack = true },
		}
	}

	t.Run("rpc error falls back", func(t *testing.T) {
		t.Parallel()
		conn, closeConn := reopenConn(reopenAgent{load: func() (acp.LoadSessionResponse, error) {
			return acp.LoadSessionResponse{}, &acp.RequestError{Code: -32603, Message: "session not found", Data: map[string]any{"why": "gone"}}
		}})
		defer closeConn()
		call := &reopenCaller{ctx: t.Context(), conn: conn}
		var refused error
		var fellBack bool
		res, err := host.Reopen(call, opts(&refused, &fellBack))
		require.NoError(t, err)
		assert.False(t, res.Loaded)
		assert.Equal(t, "new1", res.SessionID)
		assert.True(t, fellBack)
		require.Error(t, refused)
		assert.True(t, host.IsRPCError(refused))
		var re *acp.RequestError
		require.ErrorAs(t, refused, &re, "the acp-go error stays reachable for the log")
		assert.Contains(t, refused.Error(), "session not found")
		assert.Contains(t, refused.Error(), "gone", "the data stays in the log line")
		assert.Len(t, call.newOpts, 1)
		assert.Empty(t, call.loadOpts)
	})

	t.Run("load keeps config options", func(t *testing.T) {
		t.Parallel()
		conn, closeConn := reopenConn(reopenAgent{load: func() (acp.LoadSessionResponse, error) {
			return acp.LoadSessionResponse{ConfigOptions: configOpts(2)}, nil
		}})
		defer closeConn()
		call := &reopenCaller{ctx: t.Context(), conn: conn}
		var refused error
		var fellBack bool
		res, err := host.Reopen(call, opts(&refused, &fellBack))
		require.NoError(t, err)
		assert.True(t, res.Loaded)
		assert.Equal(t, "old1", res.SessionID)
		assert.False(t, fellBack)
		assert.NoError(t, refused)
		assert.Len(t, call.loadOpts, 2)
	})

	// acp-go reports a peer that disconnected mid-call as a JSON-RPC
	// -32603, so it reads as a refusal; the fallback's session/new then
	// fails on the dead connection, as the hand-written fallback did.
	t.Run("lost connection fails the fallback", func(t *testing.T) {
		t.Parallel()
		var closeConn func()
		var conn *acp.ClientSideConnection
		conn, closeConn = reopenConn(reopenAgent{load: func() (acp.LoadSessionResponse, error) {
			closeConn() // the host dies before it answers
			return acp.LoadSessionResponse{}, nil
		}})
		call := &reopenCaller{ctx: t.Context(), conn: conn}
		var refused error
		var fellBack bool
		_, err := host.Reopen(call, opts(&refused, &fellBack))
		require.Error(t, err)
		assert.True(t, fellBack)
		assert.Equal(t, "session/new", call.failed)
	})

	t.Run("cancelled context is not a refusal", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		release := make(chan struct{})
		defer close(release)
		conn, closeConn := reopenConn(reopenAgent{load: func() (acp.LoadSessionResponse, error) {
			cancel() // the session is stopping
			<-release
			return acp.LoadSessionResponse{}, &acp.RequestError{Code: -32603, Message: "late"}
		}})
		defer closeConn()
		call := &reopenCaller{ctx: ctx, conn: conn}
		var refused error
		var fellBack bool
		_, err := host.Reopen(call, opts(&refused, &fellBack))
		require.Error(t, err)
		assert.False(t, host.IsRPCError(err))
		assert.False(t, fellBack)
		assert.NoError(t, refused)
		assert.Equal(t, "session/load", call.failed)
		require.Error(t, ctx.Err(), "the caller checks ctx.Err() to return r.dropped")
	})
}

// configOpts is n advertised config options.
func configOpts(n int) []acp.SessionConfigOption {
	var out []acp.SessionConfigOption
	for i := range n {
		vals := acp.SessionConfigSelectOptionsUngrouped{{Name: "v", Value: "v"}}
		out = append(out, acp.SessionConfigOption{Select: &acp.SessionConfigOptionSelect{
			Id: acp.SessionConfigId(fmt.Sprint("opt", i)), Name: "o", Type: "select", CurrentValue: "v",
			Options: acp.SessionConfigSelectOptions{Ungrouped: &vals},
		}})
	}
	return out
}

// TestReopenCallerFail: only an agent's JSON-RPC error on a live context is
// mapped to *acphost.RPCError; every other error passes through.
func TestReopenCallerFail(t *testing.T) {
	t.Parallel()
	plain := errors.New("write: broken pipe")
	live := &reopenCaller{ctx: t.Context()}
	assert.Same(t, plain, live.fail(plain))
	rpcErr := live.fail(&acp.RequestError{Code: -32602, Message: "bad", Data: map[string]any{"k": 1}})
	var re *host.RPCError
	require.ErrorAs(t, rpcErr, &re)
	assert.Equal(t, -32602, re.Code)
	assert.JSONEq(t, `{"k":1}`, string(re.Data))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := &reopenCaller{ctx: ctx}
	refusal := &acp.RequestError{Code: -32603, Message: "x"}
	assert.Same(t, refusal, done.fail(refusal), "a cancelled context makes any error a transport error")
}
