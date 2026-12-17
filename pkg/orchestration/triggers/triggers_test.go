package triggers

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Two triggers that share a script and signal but not a repo or args make
// separate calls: the self-dev pack's issue_no_run read took the github
// pack's cached answer, so TestPacks intermittently started a run for an
// issue of another repo.
func TestScriptSignalKey(t *testing.T) {
	t.Parallel()
	sig := config.ScanSignal{Signal: config.SignalIssueNoRun, Script: "triggers.star:issue_no_run", Repo: "acme/widget", Args: map[string]any{"b": "2", "a": "1"}}
	same := sig
	same.Args = map[string]any{"a": "1", "b": "2"}
	assert.Equal(t, scriptSignalKey(sig), scriptSignalKey(same), "map order does not matter")
	otherRepo := sig
	otherRepo.Repo = "acme/other"
	assert.NotEqual(t, scriptSignalKey(sig), scriptSignalKey(otherRepo))
	otherArgs := sig
	otherArgs.Args = map[string]any{"a": "1", "b": "3"}
	assert.NotEqual(t, scriptSignalKey(sig), scriptSignalKey(otherArgs))
}

func TestFindingID(t *testing.T) {
	t.Parallel()
	f := Finding{Signal: "blocked", Subject: "js-1"}
	assert.Equal(t, "blocked:js-1", f.ID())
	assert.Equal(t, "scan:blocked:js-1", f.KeyWith("scan"), "the id is the same under any key prefix")
	assert.Equal(t, "review:blocked:js-1", f.KeyWith("review"))
}

func TestEventKey(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "abc", Event{"head_sha": "abc", "delivery": "d"}.Key(), "the commit wins")
	assert.Equal(t, "d", Event{"delivery": "d"}.Key(), "else the delivery")
}

// An event value a shell could misread is left empty for a signal check,
// as on a poll (JOB-72).
func TestEventShellVars(t *testing.T) {
	t.Parallel()
	ev := Event{"repo": "acme/app", "branch": "x; rm -rf /", "head_sha": "abc"}
	v := ev.ShellVars()
	assert.Equal(t, "acme/app", v["repo"])
	assert.Equal(t, "abc", v["head_sha"])
	assert.Equal(t, "", v["branch"])
	assert.Equal(t, "x; rm -rf /", ev.Vars()["branch"], "Vars keeps it for templates")
}

func TestPollDue(t *testing.T) {
	t.Parallel()
	e := New(nil)
	// A host is needed only for the clock of a fallback poll, so these
	// cases cover the ones that decide without it.
	assert.True(t, e.pollDue("a", config.Trigger{}), "no on, no fallback: every tick")
	assert.False(t, e.pollDue("b", config.Trigger{On: []config.TriggerEvent{{Source: "github"}}}), "on without when conditions never polls")
}

// TestPollDueFallbackWithoutOn: a trigger with fallback and no on: polls
// once per fallback, not every tick (JOB-191: selfdev's evaluate trigger).
func TestPollDueFallbackWithoutOn(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC))
	e := New(&stubHost{clk: clk})
	tr := config.Trigger{Fallback: "10m", Handler: "triggers.star:start"}
	assert.True(t, e.pollDue("evaluate", tr), "first tick polls")
	clk.Advance(50 * time.Millisecond)
	assert.False(t, e.pollDue("evaluate", tr), "the next tick does not")
	clk.Advance(9 * time.Minute)
	assert.False(t, e.pollDue("evaluate", tr), "nor before the fallback")
	clk.Advance(time.Minute)
	assert.True(t, e.pollDue("evaluate", tr), "at the fallback")
	assert.True(t, e.pollDue("other", tr), "each trigger has its own clock")
}

// A command trigger stays held by its open message, or by a task or run
// it filed before a config change. Closed history is not a hold.
func TestEvalOpenTriggerRecordKinds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, clk := sqlitetest.Open(t)
	spy := &listSpy{Store: st}
	e := New(&stubHost{st: spy, clk: clk})
	cfg := &config.Config{}
	for _, record := range []struct {
		kind   domain.Kind
		fields string
	}{
		{domain.KindTask, ""},
		{domain.KindRun, `{"workflow":"work","state":"running"}`},
		{domain.KindMessage, `{"to":"admin","from":"controller"}`},
	} {
		ticket := storetest.CreateTicket(t, st, store.NewTicket{
			Kind: record.kind, Title: "capture", Fields: json.RawMessage(record.fields),
			Meta: json.RawMessage(`{"trigger":{"name":"capture"}}`),
		})
		spy.lists = nil
		held, err := e.Eval(ctx, cfg, "capture", config.Trigger{})
		require.NoError(t, err)
		assert.False(t, held.Holds)
		assert.Equal(t, ticket.ID, held.Open)
		require.Len(t, spy.lists, 2)
		assert.Equal(t, []domain.Kind{domain.KindTask, domain.KindRun, domain.KindMessage}, spy.lists[1].Kinds)
		storetest.Close(t, st, ticket.ID, "done")
	}
	state, err := e.Eval(ctx, cfg, "capture", config.Trigger{})
	require.NoError(t, err)
	assert.True(t, state.Holds)
	assert.Empty(t, state.Open)
}

// TestCooldownForOwnSession: a pass that starts and closes a plan session
// and changes nothing else backs off to the cap, and a run that starts
// resets it (JOB-235).
func TestCooldownForOwnSession(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	e := New(&stubHost{st: st, clk: clk})
	const name = "replan"
	tr := config.Trigger{Cooldown: "10m", CooldownMax: "2h"}

	// pass files the trigger's ticket, starts a plan session for it, then
	// closes both a minute later, and returns when the newest one closed.
	pass := func() time.Time {
		t.Helper()
		task := storetest.CreateTicket(t, st, store.NewTicket{
			Kind: domain.KindTask, Title: "Plan next step",
			Meta: json.RawMessage(`{"trigger":{"name":"` + name + `"}}`),
		})
		clk.Advance(time.Second)
		sess := storetest.CreateSession(t, st, "plan")
		clk.Advance(time.Minute)
		storetest.Close(t, st, sess.ID, "done")
		return storetest.Close(t, st, task.ID, "done").ClosedAt
	}
	// wait returns the cooldown once the plain one has passed, where the
	// backoff is read.
	wait := func(base time.Time) time.Duration {
		t.Helper()
		clk.Set(base.Add(10*time.Minute + time.Second))
		d, err := e.cooldownFor(t.Context(), name, tr, base)
		require.NoError(t, err)
		return d
	}

	var base time.Time
	for i, want := range []time.Duration{20 * time.Minute, 40 * time.Minute, 80 * time.Minute, 2 * time.Hour, 2 * time.Hour} {
		base = pass()
		assert.Equal(t, want, wait(base), "after idle pass %d", i+1)
		clk.Set(base.Add(want))
	}

	// A run starts: the next pass is not idle, so the wait is plain again.
	clk.Set(base.Add(time.Hour))
	storetest.CreateRun(t, st, "w", "", nil)
	clk.Set(base.Add(2*time.Hour - time.Second))
	d, err := e.cooldownFor(t.Context(), name, tr, base)
	require.NoError(t, err)
	assert.Equal(t, 10*time.Minute, d, "a run started since the last pass")
}

// TestPassConfigInEngine: pass code takes the config the pass holds
// (JOB-104). Only the entry points that begin a new pass, an event job
// (Events) and a check replay (checkLoop), read the host's live config. It
// is the engine's half of pkg/orchestration/control's TestPassReadsConfigOnce, which
// cannot follow calls through the Host interface.
func TestPassConfigInEngine(t *testing.T) {
	t.Parallel()
	allowed := map[string]bool{"Events": true, "checkLoop": true}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range af.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil || allowed[fd.Name.Name] {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "Config" {
					return true
				}
				if inner, ok := sel.X.(*ast.SelectorExpr); ok && inner.Sel.Name == "host" {
					t.Errorf("%s: %s reads the live config; take the pass cfg instead", fset.Position(call.Pos()), fd.Name.Name)
				}
				return true
			})
		}
	}
}

// TestTriggerListParallel (#522): List evaluates trigger checks concurrently
// and keeps the result sorted by trigger name.
func TestTriggerListParallel(t *testing.T) {
	t.Parallel()
	var (
		mu   sync.Mutex
		seen int
		both = make(chan struct{})
	)
	cfg := &config.Config{
		Triggers: map[string]config.Trigger{
			"b": {When: config.TriggerWhen{Check: "b"}, Ticket: &config.TriggerTicket{Title: "b", Pool: "plan"}},
			"a": {When: config.TriggerWhen{Check: "a"}, Ticket: &config.TriggerTicket{Title: "a", Pool: "plan"}},
		},
	}
	eng, h := newTestHarness(t, cfg)
	h.runCheck = func(ctx context.Context, _ string) (CommandRun, error) {
		mu.Lock()
		seen++
		if seen == 2 {
			close(both)
		}
		mu.Unlock()
		select {
		case <-both:
			return CommandRun{Exit: "1"}, nil
		case <-ctx.Done():
			return CommandRun{Exit: "timeout"}, ctx.Err()
		}
	}
	infos, err := eng.List(t.Context(), cfg)
	require.NoError(t, err)
	require.Len(t, infos, 2)
	assert.Equal(t, "a", infos[0].Name)
	assert.Equal(t, "b", infos[1].Name)
	for _, in := range infos {
		assert.Equal(t, "check exited 1", in.Why, in.Name+": ran concurrently with sibling check")
	}
}

func TestEventMatch(t *testing.T) {
	t.Parallel()
	payload, err := json.Marshal(map[string]any{
		"action": "completed",
		"workflow_run": map[string]any{
			"name": "CI", "path": ".github/workflows/ci.yml", "head_branch": "master",
			"head_sha": "abc", "conclusion": "success",
		},
		"repository": map[string]any{"full_name": "acme/app"},
	})
	require.NoError(t, err)
	ev := EventOf(domain.InboxItem{Source: "github", DeliveryID: "d", Kind: "workflow_run", RepoOrTeam: "acme/app", Payload: payload})
	assert.Equal(t, "abc", ev["head_sha"])
	m := config.EventMatch{Event: "workflow_run", Workflow: "ci", Branch: "Master", Conclusion: "success", Repo: "acme/app"}
	assert.True(t, ev.Matches("github", m), "workflow by file name, case-insensitive")
	m.Workflow = "CI"
	assert.True(t, ev.Matches("github", m), "workflow by name")
	assert.False(t, ev.Matches("linear", m))
	m.Label = "x"
	assert.False(t, ev.Matches("github", m))
}
