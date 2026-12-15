package sessionrun_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func sources(parts []sessionrun.PromptPart) []string {
	out := make([]string, len(parts))
	for i, p := range parts {
		out[i] = p.Source
	}
	return out
}

func basePools() map[string]config.Pool {
	return map[string]config.Pool{
		"dev":  {Agent: "fake", Dir: "/tmp", Prompt: "POOL-DEV"},
		"plan": {Agent: "fake", Dir: "/tmp", Prompt: "POOL-PLAN"},
		"chat": {Agent: "fake", Dir: "/tmp", Type: "chat", Prompt: "POOL-CHAT"},
	}
}

func TestAssembleOrder(t *testing.T) {
	t.Parallel()
	run := domain.Ticket{ID: "js-r1", Kind: domain.KindRun, Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`)}
	step := domain.Ticket{ID: "js-s1", Kind: domain.KindStep, Pool: "dev", ParentID: run.ID, Fields: json.RawMessage(`{"run":"js-r1","step":"implement"}`)}
	cfg := &config.Config{
		Pools: basePools(),
		PromptRules: []config.PromptRule{
			{Name: "t1", Text: "T1", At: config.RuleTurn},
			{Name: "sys", Text: "SYS", At: config.RuleSystem},
			{Name: "aft", Text: "AFT", At: config.RuleAfter},
			{Name: "bef", Text: "BEF", At: config.RuleBefore},
			{Name: "t2", Text: "T2", At: config.RuleTurn, Match: config.RuleMatch{Pools: []string{"dev"}}},
			{Name: "impl", Text: "IMPL", At: config.RuleTurn, Match: config.RuleMatch{Steps: []string{"implement"}, Workflows: []string{"pr-*"}}},
			{Name: "chatonly", Text: "CHAT", At: config.RuleTurn, Match: config.RuleMatch{Chat: new(true)}},
		},
	}
	rules := sessionrun.Rules{
		Config: cfg,
		Get: func(_ context.Context, id string) (domain.Ticket, error) {
			if id == run.ID {
				return run, nil
			}
			return domain.Ticket{}, domain.ErrNotFound
		},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	ctx := t.Context()
	body := sessionrun.PromptPart{Source: "ticket", Text: "BODY"}

	first := rules.Assemble(ctx, sessionrun.Turn{Pool: "dev", Kind: sessionrun.TurnTicket, Ticket: &step, System: true, PoolPrompt: true}, body)
	assert.Equal(t, []string{"rule:sys", "rule:bef", "pool", "rule:aft", "rule:t1", "rule:t2", "rule:impl", "ticket"}, sources(first))
	assert.Equal(t, "SYS\n\nBEF\n\nPOOL-DEV\n\nAFT\n\nT1\n\nT2\n\nIMPL\n\nBODY", sessionrun.JoinParts(first))

	later := rules.Assemble(ctx, sessionrun.Turn{Pool: "dev", Kind: sessionrun.TurnTicket, Ticket: &step, PoolPrompt: true}, body)
	assert.NotContains(t, sources(later), "rule:sys", "system rules once per host")

	plan := rules.Assemble(ctx, sessionrun.Turn{Pool: "plan", Kind: sessionrun.TurnTicket, Ticket: &step, PoolPrompt: true}, body)
	assert.Equal(t, []string{"rule:bef", "pool", "rule:aft", "rule:t1", "rule:impl", "ticket"}, sources(plan), "t2 is dev only")

	msg := rules.Assemble(ctx, sessionrun.Turn{Pool: "chat", Kind: sessionrun.TurnMessage}, sessionrun.PromptPart{Source: "messages", Text: "M"})
	assert.Equal(t, []string{"rule:t1", "rule:chatonly", "messages"}, sources(msg))
	firstMsg := rules.Assemble(ctx, sessionrun.Turn{Pool: "chat", Kind: sessionrun.TurnMessage, System: true, PoolPrompt: true}, sessionrun.PromptPart{Source: "messages", Text: "M"})
	assert.Equal(t, []string{"rule:sys", "rule:bef", "pool", "rule:aft", "rule:t1", "rule:chatonly", "messages"}, sources(firstMsg))
	assert.Equal(t, []string{"sys", "bef", "aft", "t1", "chatonly"}, sessionrun.RuleNames(firstMsg))
}

func TestRuleCommand(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	var gotEv sessionrun.RuleEvent
	cfg := &config.Config{
		Pools: basePools(),
		PromptRules: []config.PromptRule{
			{Name: "echo", Text: "STATIC", At: config.RuleTurn, Command: "echo"},
			{Name: "fails", At: config.RuleTurn, Command: "fails"},
			{Name: "slow", At: config.RuleTurn, Command: "slow", Timeout: "1ms"},
			{Name: "big", At: config.RuleTurn, Command: "big"},
		},
	}
	noGet := func(context.Context, string) (domain.Ticket, error) { return domain.Ticket{}, domain.ErrNotFound }
	rules := sessionrun.Rules{
		Config: cfg,
		Get:    noGet,
		Log:    slog.New(slog.NewTextHandler(&logs, nil)),
		Command: func(ctx context.Context, _ string, cmd string, stdin io.Reader, stdout, _ io.Writer) error {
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
		},
	}
	tk := domain.Ticket{
		ID: "js-1", Project: "js", Kind: domain.KindTask, Title: "x", Pool: "dev",
		Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":205}}`),
	}
	parts := rules.Assemble(t.Context(), sessionrun.Turn{Session: "js-s", Pool: "dev", Agent: "fake", Project: "js", Kind: sessionrun.TurnTicket, Ticket: &tk}, sessionrun.PromptPart{Source: "ticket"})
	assert.Equal(t, []string{"rule:echo", "rule:big", "ticket"}, sources(parts))
	assert.Equal(t, "STATIC\n\nHOOK-OUT", parts[0].Text)
	assert.Len(t, parts[1].Text, config.MaxRuleOutput)
	assert.Equal(t, sessionrun.RuleEvent{
		Rule: "echo", At: config.RuleTurn, Session: "js-s", Pool: "dev", Agent: "fake", Project: "js",
		Turn: sessionrun.TurnTicket, Ticket: tk.ID, Repo: "gfx-labs/jobshop",
	}, gotEv)

	out := logs.String()
	assert.Contains(t, out, `msg="prompt rule command failed" rule=fails`)
	assert.Contains(t, out, `msg="prompt rule command timed out" rule=slow`)
	assert.Contains(t, out, `msg="prompt rule command output truncated" rule=big`)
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
	var logs bytes.Buffer
	rules := sessionrun.Rules{
		Config: &config.Config{
			Pools: basePools(),
			PromptRules: []config.PromptRule{
				{Name: "mem", At: config.RuleSystem, Memory: &config.RuleMemory{Dir: mem, Cap: 20}},
				{Name: "none", At: config.RuleSystem, Memory: &config.RuleMemory{}},
				{Name: "gone", At: config.RuleSystem, Memory: &config.RuleMemory{Dir: filepath.Join(mem, "absent")}},
			},
		},
		Get: func(context.Context, string) (domain.Ticket, error) { return domain.Ticket{}, domain.ErrNotFound },
		Log: slog.New(slog.NewTextHandler(&logs, nil)),
	}
	tk := domain.Ticket{ID: "js-1", Project: "js", Kind: domain.KindTask, Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":266}}`)}

	parts := rules.Assemble(t.Context(), sessionrun.Turn{Pool: "dev", Kind: sessionrun.TurnTicket, Ticket: &tk, System: true}, sessionrun.PromptPart{Source: "ticket"})
	assert.Equal(t, []string{"rule:mem", "ticket"}, sources(parts))
	for _, s := range []string{"GLOBAL-MEM", "REPO-MEM", "DEV-MEM xxxxxxxxxxxx\n", "- logs: Read host logs (" + filepath.Join(mem, "skills/logs/SKILL.md") + ")"} {
		assert.Contains(t, parts[0].Text, s)
	}
	assert.NotContains(t, parts[0].Text, strings.Repeat("x", 13))
	assert.Contains(t, logs.String(), `msg="memory file over cap, truncated" rule=mem file=memory/pool/dev.md chars=58`)

	plan := rules.Assemble(t.Context(), sessionrun.Turn{Pool: "plan", Kind: sessionrun.TurnMessage, System: true}, sessionrun.PromptPart{Source: "messages"})
	assert.Contains(t, plan[0].Text, "GLOBAL-MEM")
	assert.NotContains(t, plan[0].Text, "REPO-MEM")
	assert.NotContains(t, plan[0].Text, "DEV-MEM")

	later := rules.Assemble(t.Context(), sessionrun.Turn{Pool: "dev", Kind: sessionrun.TurnTicket, Ticket: &tk}, sessionrun.PromptPart{Source: "ticket"})
	assert.Equal(t, []string{"ticket"}, sources(later))
}
