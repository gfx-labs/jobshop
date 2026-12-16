package sessionmanager

import (
	"context"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/outage"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/support/clock"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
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
		return `projects:
  js: {}
agents:
  fake: {command: x}
pools:
  chat: {agent: fake, dir: /tmp, type: chat}
` + "prompt_rules:\n  - {name: keep, text: KEEP}\n" + extra
	}
	c, _ := testSession(t)
	setConfig := func(yaml string) {
		testutil.WriteText(t, c.Root.Config(), yaml)
		cfg, err := config.Load(c.Root)
		require.NoError(t, err)
		c.Config = func() *config.Config { return cfg }
	}
	setConfig(rules("  - {name: edit, text: EDIT-1}\n  - {name: gone, text: GONE}\n" +
		"  - {name: once, text: ONCE-1, inject: once}\n  - {name: every, text: EVERY, inject: always}\n"))
	ctx := t.Context()
	ts := sessionrun.Turn{Pool: "chat", Kind: turnMessage}
	body := PromptPart{Source: "messages", Text: "M"}
	r := &runner{c: c, pool: "chat", log: c.Log}

	turn := func() string { return r.useParts(c.Assemble(ctx, ts, body)) }

	assert.Equal(t, "KEEP\n\nEDIT-1\n\nGONE\n\nONCE-1\n\nEVERY\n\nM", turn())

	setConfig(rules("  - {name: edit, text: EDIT-2}\n" +
		"  - {name: once, text: ONCE-2, inject: once}\n  - {name: every, text: EVERY, inject: always}\n"))
	assert.Equal(t, "Updated prompt rule \"edit\":\n\nEDIT-2\n\nEVERY\n\n"+
		"Prompt rule \"gone\" no longer applies.\n\nM", turn())
	assert.Equal(t, []string{"edit", "every"}, r.turnRules)

	assert.Equal(t, "EVERY\n\nM", turn(), "nothing changed: only the always rule")

	r.resetInjected()
	assert.Equal(t, "KEEP\n\nEDIT-2\n\nONCE-2\n\nEVERY\n\nM", turn(), "after context loss everything again")

	// session prompt shows the skipped parts with their status.
	_, all, _ := sessionrun.Dedupe(c.Config(), r.injected, c.Assemble(ctx, ts, body))
	assert.Equal(t, "=== rule:keep (unchanged, not sent) ===\n\n=== rule:edit (unchanged, not sent) ===\n\n"+
		"=== rule:once (unchanged, not sent) ===\n\n=== rule:every (always) ===\nEVERY\n\n=== messages ===\nM\n", sessionrun.RenderParts(all))
}

// TestUnclosedTurnFirstReleaseNoFailure (#241): the first turn that ends
// holding a step releases it deferred without counting a failure; a
// second unclosed release of the same step counts one.
func TestUnclosedTurnFirstReleaseNoFailure(t *testing.T) {
	t.Parallel()
	c, sess := testSession(t)
	ctx := t.Context()

	step, err := store.Create(ctx, c.Store, "admin", store.NewTicket{Project: "js", Kind: domain.KindStep, Title: "implement", Pool: "dev", Fields: json.RawMessage(`{"run":"x","step":"implement","retries":3}`)})
	require.NoError(t, err)
	r := &runner{c: c, id: sess.ID, log: c.Log}
	get := func() domain.Ticket {
		tk, err := c.Store.Get(ctx, step.ID)
		require.NoError(t, err)
		return tk
	}
	failures := func() int {
		got := get()
		f, err := domain.DecodeFields[domain.StepFields](got)
		require.NoError(t, err)
		return f.Failures
	}
	turn := func() domain.Ticket {
		_, err := c.Store.Update(ctx, "controller", step.ID, store.Update{DeferUntil: &time.Time{}})
		require.NoError(t, err)
		_, _, err = c.Store.Claim(ctx, step.ID, sess.ID, time.Hour)
		require.NoError(t, err)
		// ticketID "" skips the reminder turn (no agent connection here).
		r.afterTurn(ctx, nil, "")
		return get()
	}

	got := turn()
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.After(c.Clock.Now()), "deferred")
	assert.Equal(t, 0, failures(), "first unclosed turn is not a failure")

	got = turn()
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.After(c.Clock.Now()), "deferred")
	assert.Equal(t, 1, failures(), "a repeat counts")
}

func testSession(t *testing.T) (*Manager, domain.Ticket) {
	t.Helper()
	root := config.Root{Dir: t.TempDir()}
	clk := clock.NewFake(time.Date(2026, 11, 3, 8, 0, 0, 0, time.UTC))
	st, err := sqlite.Open(t.Context(), filepath.Join(root.Dir, "db"), sqlite.Options{Prefix: func(p string) string { return p }, Now: clk.Now})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	c := &Manager{
		Root: root, Super: NewSupervisor(), Log: slog.New(slog.DiscardHandler),
		Store: st, Clock: clk, Outages: &outage.Tracker{},
		Config:    func() *config.Config { return &config.Config{} },
		StepEvent: func(context.Context, *config.Config, domain.Ticket) {},
	}
	sess, err := store.Create(t.Context(), c.Store, "admin", store.NewTicket{Project: "js", Kind: domain.KindSession, Title: "s", Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	require.NoError(t, err)
	return c, sess
}

// TestSendWakesRunner: a message for a session ends its runner's idle
// wait at once instead of at the next poll (#603).
func TestSendWakesRunner(t *testing.T) {
	t.Parallel()
	c, sess := testSession(t)

	r := &runner{restartWake: make(chan struct{}, 1)}
	c.Super.runners[sess.ID] = r
	_, err := c.QueueMessage(t.Context(), sess, "", "hi", domain.MessageFields{From: "desk:alice"})
	require.NoError(t, err)
	select {
	case <-r.restartWake:
	default:
		t.Fatal("runner not woken")
	}
}
