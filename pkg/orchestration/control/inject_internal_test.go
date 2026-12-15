package control

import (
	"encoding/json"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDedupeTurns: a resumed session over three turns with one rule
// unchanged, one edited and one removed gets the exact text below each
// turn; a reset (context loss) sends everything again; inject once and
// always (#397).
func TestDedupeTurns(t *testing.T) {
	t.Parallel()
	rules := func(extra string) string {
		return rulesBase + "prompt_rules:\n  - {name: keep, text: KEEP}\n" + extra
	}
	c, _ := rulesController(t, rules("  - {name: edit, text: EDIT-1}\n  - {name: gone, text: GONE}\n"+
		"  - {name: once, text: ONCE-1, inject: once}\n  - {name: every, text: EVERY, inject: always}\n"))
	ctx := t.Context()
	ts := turnSpec{pool: "chat", kind: turnMessage}
	body := PromptPart{Source: "messages", Text: "M"}
	r := &runner{c: c, pool: "chat", log: c.log}

	turn := func() string { return r.useParts(c.assemble(ctx, ts, body)) }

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
	_, all, _ := dedupe(c.config(), r.injected, c.assemble(ctx, ts, body))
	assert.Equal(t, "=== rule:keep (unchanged, not sent) ===\n\n=== rule:edit (unchanged, not sent) ===\n\n"+
		"=== rule:once (unchanged, not sent) ===\n\n=== rule:every (always) ===\nEVERY\n\n=== messages ===\nM\n", renderParts(all))
}

// setConfig swaps c's config for cfgYAML, as a reload would.
func setConfig(t *testing.T, c *Controller, cfgYAML string) {
	t.Helper()
	require.NoError(t, os.WriteFile(c.root.Config(), []byte(cfgYAML), 0o600))
	cfg, err := config.Load(c.root)
	require.NoError(t, err)
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	c.live.Store(lc)
}

// TestUnclosedTurnFirstReleaseNoFailure (#241): the first turn that ends
// holding a step releases it deferred without counting a failure; a
// second unclosed release of the same step counts one.
func TestUnclosedTurnFirstReleaseNoFailure(t *testing.T) {
	t.Parallel()
	c, clk, _ := subController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	step := mkTicket(t, c, store.NewTicket{Kind: domain.KindStep, Title: "implement", Pool: "dev", Fields: json.RawMessage(`{"run":"x","step":"implement","retries":3}`)})
	r := &runner{c: c, id: sess.ID, log: slog.New(slog.DiscardHandler)}
	failures := func() int {
		got, err := c.store.Get(ctx, step.ID)
		require.NoError(t, err)
		f, err := domain.DecodeFields[domain.StepFields](got)
		require.NoError(t, err)
		return f.Failures
	}
	turn := func() domain.Ticket {
		_, err := c.store.Update(ctx, "controller", step.ID, store.Update{DeferUntil: &time.Time{}})
		require.NoError(t, err)
		_, _, err = c.store.Claim(ctx, step.ID, sess.ID, time.Hour)
		require.NoError(t, err)
		// ticketID "" skips the reminder turn (no agent connection here).
		r.afterTurn(ctx, nil, "")
		got, err := c.store.Get(ctx, step.ID)
		require.NoError(t, err)
		return got
	}

	got := turn()
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.After(clk.now()), "deferred")
	assert.Equal(t, 0, failures(), "first unclosed turn is not a failure")

	got = turn()
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.After(clk.now()), "deferred")
	assert.Equal(t, 1, failures(), "a repeat counts")
}
