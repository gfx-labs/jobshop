package triggers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

type timeoutRecord struct {
	poller  string
	timeout time.Duration
	args    []any
}

type engineHost struct {
	Host
	t          *testing.T
	st         store.Store
	clk        *clock.Fake
	cfg        *config.Config
	background bool
	wg         sync.WaitGroup
	tickMu     sync.Mutex
	metrics    *telemetry.Metrics

	runCheck    func(ctx context.Context, cmd string) (CommandRun, error)
	fire        func(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev Event) (domain.Ticket, error)
	linearFound func(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]Finding, error)
	linearBusy  func(ctx context.Context, key string) (bool, error)

	mu       sync.Mutex
	timeouts []timeoutRecord
}

func newEngineHarness(t *testing.T, cfg *config.Config) (*Engine, *engineHost) {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	if cfg == nil {
		cfg = &config.Config{}
	}
	if cfg.DefaultProject == "" {
		cfg.DefaultProject = "js"
	}
	if cfg.Projects == nil {
		cfg.Projects = map[string]config.Project{"js": {}}
	}
	if cfg.Pools == nil {
		cfg.Pools = map[string]config.Pool{
			"dev":  {Project: "js"},
			"plan": {Project: "js"},
		}
	}
	h := &engineHost{t: t, st: st, clk: clk, cfg: cfg}
	t.Cleanup(h.wg.Wait)
	return New(h), h
}

func (h *engineHost) Config() *config.Config { return h.cfg }
func (h *engineHost) Now() time.Time         { return h.clk.Now() }
func (h *engineHost) Started() time.Time     { return sqlitetest.DefaultTime }
func (h *engineHost) Log() *slog.Logger      { return testutil.DiscardLog() }
func (h *engineHost) Store() store.Store     { return h.st }
func (h *engineHost) Background() bool       { return h.background }
func (h *engineHost) Context() context.Context {
	return h.t.Context()
}
func (h *engineHost) Go(fn func())   { h.wg.Go(fn) }
func (h *engineHost) Draining() bool { return false }

func (h *engineHost) TriggerTook(ctx context.Context, name string, took time.Duration) {
	if h.metrics != nil {
		h.metrics.RecordTrigger(ctx, name, took)
	}
}

func (h *engineHost) LockTick(context.Context, string, string) func() {
	h.tickMu.Lock()
	return h.tickMu.Unlock
}

func (h *engineHost) RootSpan(ctx context.Context, _ string, _ ...attribute.KeyValue) (context.Context, trace.Span) {
	return ctx, trace.SpanFromContext(ctx)
}

func (h *engineHost) TimedOut(poller string, timeout time.Duration, args ...any) {
	h.mu.Lock()
	h.timeouts = append(h.timeouts, timeoutRecord{poller: poller, timeout: timeout, args: args})
	h.mu.Unlock()
}

func (h *engineHost) RunCheck(ctx context.Context, cmd string) (CommandRun, error) {
	if h.runCheck == nil {
		return CommandRun{Exit: "code 1"}, nil
	}
	return h.runCheck(ctx, cmd)
}

func (h *engineHost) Fire(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev Event) (domain.Ticket, error) {
	if h.fire != nil {
		return h.fire(ctx, cfg, name, tr, key, ev)
	}
	a, err := PlanEvent(cfg, name, tr, key, ev)
	if err != nil {
		return domain.Ticket{}, err
	}
	if a.Ticket.Project == "" {
		a.Ticket.Project = "js"
	}
	return store.Create(ctx, h.st, "controller", a.Ticket)
}

func (h *engineHost) FireFinding(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, s Finding) (domain.Ticket, bool, error) {
	p, m, err := PlanFinding(cfg, name, tr, s, func(string, string) (string, error) { return "", nil })
	if err != nil {
		return domain.Ticket{}, false, err
	}
	if existing, err := store.OpenRun(ctx, h.st, p.Workflow, p.Key); err == nil {
		return existing, true, nil
	}
	title := p.Title
	if title == "" {
		title = "Run " + p.Workflow + " " + p.Key
	}
	fields, err := json.Marshal(domain.RunFields{Workflow: p.Workflow, Key: p.Key, Vars: p.Vars, State: domain.RunRunning})
	if err != nil {
		return domain.Ticket{}, false, err
	}
	meta, err := json.Marshal(map[string]any{Pack: m})
	if err != nil {
		return domain.Ticket{}, false, err
	}
	run, err := store.Create(ctx, h.st, "controller", store.NewTicket{
		Project: "js", Kind: domain.KindRun, Title: title, Fields: fields, Meta: meta,
	})
	if err != nil {
		return domain.Ticket{}, false, err
	}
	sf, err := json.Marshal(domain.StepFields{Run: run.ID, Step: "work", Index: 0})
	if err != nil {
		return domain.Ticket{}, false, err
	}
	_, err = store.Create(ctx, h.st, "controller", store.NewTicket{
		Project: "js", Kind: domain.KindStep, Title: "Step " + s.Subject, Pool: "plan", ParentID: run.ID, Fields: sf,
	})
	return run, false, err
}

func (h *engineHost) QuarantinedPools(*config.Config) []Finding           { return nil }
func (h *engineHost) JournalAt(string) time.Time                          { return time.Time{} }
func (h *engineHost) WaitsOnQuestion(context.Context, domain.Ticket) bool { return false }

func (h *engineHost) LinearIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]Finding, error) {
	if h.linearFound == nil {
		return nil, nil
	}
	return h.linearFound(ctx, cfg, sig)
}

func (h *engineHost) LinearIssueBusy(ctx context.Context, key string) (bool, error) {
	if h.linearBusy == nil {
		return false, nil
	}
	return h.linearBusy(ctx, key)
}

func (h *engineHost) triggerRuns(name string) []domain.Ticket {
	h.t.Helper()
	rs, err := h.st.List(h.t.Context(), store.Filter{
		Kind: domain.KindRun, MetaPack: Pack, MetaKey: "name", MetaValue: name, Order: store.OrderNewest,
	})
	require.NoError(h.t, err)
	return rs
}

func (h *engineHost) runKeys(name string) []string {
	h.t.Helper()
	var keys []string
	for _, r := range h.triggerRuns(name) {
		f, err := domain.DecodeFields[domain.RunFields](r)
		require.NoError(h.t, err)
		keys = append(keys, f.Key)
	}
	return keys
}

func (h *engineHost) closeRun(r domain.Ticket) {
	h.t.Helper()
	steps, err := store.Children(h.t.Context(), h.st, r.ID)
	require.NoError(h.t, err)
	for _, s := range steps {
		if s.Status != domain.StatusClosed {
			storetest.Close(h.t, h.st, s.ID, "done")
		}
	}
	storetest.Close(h.t, h.st, r.ID, "done")
}

func (h *engineHost) markNeedsHuman(r domain.Ticket) {
	h.t.Helper()
	f, err := domain.DecodeFields[domain.RunFields](r)
	require.NoError(h.t, err)
	f.State = domain.RunNeedsHuman
	raw, err := json.Marshal(f)
	require.NoError(h.t, err)
	_, err = h.st.Update(h.t.Context(), "controller", r.ID, store.Update{Fields: raw})
	require.NoError(h.t, err)
}

func scanPrefixConfig() *config.Config {
	return &config.Config{
		Triggers: map[string]config.Trigger{
			"intake": {
				When:     config.TriggerWhen{Scan: []config.ScanSignal{{Signal: "review_requested", Check: "reviews"}}},
				Run:      &config.TriggerRun{Workflow: "pr-review", KeyPrefix: "review", Vars: map[string]string{"subject": "{{.subject}}"}},
				Cooldown: "10m",
				MaxRuns:  2,
			},
			"plain": {
				When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: "review_requested", Check: "plain"}}},
				Run:  &config.TriggerRun{Workflow: "plain-check", Vars: map[string]string{"subject": "{{.subject}}"}},
			},
		},
	}
}

// TestScanKeyPrefix (JOB-95): a key_prefix trigger keys and titles its
// runs review:<signal>:<subject>, they are still scan runs, and
// cooldown and max_runs apply to them.
func TestScanKeyPrefix(t *testing.T) {
	t.Parallel()
	eng, h := newEngineHarness(t, scanPrefixConfig())
	ctx := t.Context()
	h.runCheck = func(_ context.Context, cmd string) (CommandRun, error) {
		if cmd == "reviews" {
			return CommandRun{Stdout: "5@abc review requested\n"}, nil
		}
		return CommandRun{Exit: "code 1"}, nil
	}

	infos, err := eng.List(ctx, h.cfg)
	require.NoError(t, err)
	for _, in := range infos {
		if in.Name == "intake" {
			assert.Equal(t, []string{"review:review_requested:5@abc"}, in.Findings)
		}
	}

	eng.Run(ctx, h.cfg)
	rs := h.triggerRuns("intake")
	require.Len(t, rs, 1)
	assert.Equal(t, []string{"review:review_requested:5@abc"}, h.runKeys("intake"))
	assert.Equal(t, "Run pr-review review:review_requested:5@abc", rs[0].Title)
	assert.Equal(t, "intake/review:review_requested:5@abc", MetaString(rs[0].Meta, Pack, "key"))
	assert.Equal(t, "review_requested:5@abc", MetaString(rs[0].Meta, Pack, FindingMetaKey))
	assert.True(t, IsScanRun(rs[0]), "a prefixed run is a scan run")

	eng.Run(ctx, h.cfg)
	assert.Len(t, h.triggerRuns("intake"), 1, "open run holds the key")

	h.closeRun(rs[0])
	eng.Run(ctx, h.cfg)
	assert.Len(t, h.triggerRuns("intake"), 1, "cooldown")

	h.clk.Advance(11 * time.Minute)
	eng.Run(ctx, h.cfg)
	rs = h.triggerRuns("intake")
	require.Len(t, rs, 2, "past the cooldown")

	h.closeRun(rs[0])
	h.clk.Advance(11 * time.Minute)
	eng.Run(ctx, h.cfg)
	assert.Len(t, h.triggerRuns("intake"), 2, "max_runs 2")
}

// TestScanKeyPrefixHold (JOB-95, #704): the cross-trigger hold is on the
// signal and subject, so a prefixed trigger and a default one share it.
func TestScanKeyPrefixHold(t *testing.T) {
	t.Parallel()
	eng, h := newEngineHarness(t, scanPrefixConfig())
	ctx := t.Context()
	h.runCheck = func(_ context.Context, cmd string) (CommandRun, error) {
		switch cmd {
		case "reviews":
			return CommandRun{Stdout: "5@abc\n"}, nil
		case "plain":
			return CommandRun{Stdout: "5@abc\n9@fed\n"}, nil
		}
		return CommandRun{Exit: "code 1"}, nil
	}

	eng.Run(ctx, h.cfg)
	assert.Equal(t, []string{"review:review_requested:5@abc"}, h.runKeys("intake"))
	assert.Equal(t, []string{"scan:review_requested:9@fed"}, h.runKeys("plain"),
		"5@abc is held by intake's open run under another prefix")

	infos, err := eng.List(ctx, h.cfg)
	require.NoError(t, err)
	for _, in := range infos {
		if in.Name == "plain" {
			assert.Contains(t, in.Why, "scan:review_requested:5@abc: run ")
		}
	}
}

func scanEventConfig() *config.Config {
	return &config.Config{
		Triggers: map[string]config.Trigger{
			"review": {
				On:       []config.TriggerEvent{{GitHub: &config.EventMatch{Event: "pull_request", Action: "review_requested"}}},
				Fallback: "15m",
				When: config.TriggerWhen{Scan: []config.ScanSignal{{
					Signal: "review_requested",
					Check:  "pr={{.event.pr}} branch={{.event.branch}}",
				}}},
				Run: &config.TriggerRun{Workflow: "pr-review", Vars: map[string]string{"subject": "{{.subject}}"}},
			},
			"plain": {
				When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: "plain", Check: "plain-check"}}},
				Run:  &config.TriggerRun{Workflow: "plain-check", Vars: map[string]string{"subject": "{{.subject}}"}},
			},
		},
	}
}

func pullRequestItem(delivery, action string, n int, branch, sha string) domain.InboxItem {
	p, _ := json.Marshal(map[string]any{
		"action":       action,
		"number":       n,
		"pull_request": map[string]any{"head": map[string]any{"ref": branch, "sha": sha}},
	})
	return domain.InboxItem{Source: "github", DeliveryID: delivery, Kind: "pull_request", RepoOrTeam: "acme/app", Number: int64(n), Payload: p}
}

func dispatchEvent(ctx context.Context, eng *Engine, cfg *config.Config, items ...domain.InboxItem) {
	for _, it := range items {
		ev := EventOf(it)
		for name, tr := range cfg.Triggers {
			if len(tr.On) > 0 && On(tr, ev) {
				eng.OnEvent(ctx, cfg, name, tr, ev)
			}
		}
	}
}

// TestScanTriggerOn (JOB-72): an event runs the signal check at once with
// the event's fields, the fallback poll does not fire the same subject
// again, and the poll alone still fires a new one.
func TestScanTriggerOn(t *testing.T) {
	t.Parallel()
	eng, h := newEngineHarness(t, scanEventConfig())
	ctx := t.Context()
	reviews := []string{"5@abc review requested", "7@def review requested"}
	var seen []string
	h.runCheck = func(_ context.Context, cmd string) (CommandRun, error) {
		if cmd == "plain-check" {
			return CommandRun{Exit: "code 1"}, nil
		}
		seen = append(seen, cmd)
		prefix, _, _ := strings.Cut(strings.TrimPrefix(cmd, "pr="), " ")
		var lines []string
		for _, line := range reviews {
			if prefix == "" || strings.HasPrefix(line, prefix) {
				lines = append(lines, line)
			}
		}
		if len(lines) == 0 {
			return CommandRun{Exit: "code 1"}, nil
		}
		return CommandRun{Stdout: strings.Join(lines, "\n") + "\n"}, nil
	}

	dispatchEvent(ctx, eng, h.cfg, pullRequestItem("d1", "closed", 5, "feat", "abc"))
	assert.Empty(t, h.runKeys("review"), "other action: no check")
	assert.Empty(t, seen)

	dispatchEvent(ctx, eng, h.cfg, pullRequestItem("d2", "review_requested", 5, "feat;rm -rf x", "abc"))
	assert.Equal(t, []string{"scan:review_requested:5@abc"}, h.runKeys("review"), "the event narrows the check to its PR")
	assert.Equal(t, []string{"pr=5 branch="}, seen, "event fields reach the check; unsafe ones are empty")

	eng.Run(ctx, h.cfg) // first poll
	assert.ElementsMatch(t, []string{"scan:review_requested:5@abc", "scan:review_requested:7@def"}, h.runKeys("review"),
		"the poll lists every PR; 5 already has a run")
	assert.Equal(t, []string{"pr=5 branch=", "pr= branch="}, seen)

	reviews = append(reviews, "9@fed")
	eng.Run(ctx, h.cfg)
	assert.Len(t, h.runKeys("review"), 2, "within fallback: not polled")
	assert.Len(t, seen, 2, "the check did not run")

	h.clk.Advance(16 * time.Minute)
	eng.Run(ctx, h.cfg)
	assert.Contains(t, h.runKeys("review"), "scan:review_requested:9@fed", "the fallback poll fires without an event")
	assert.Len(t, h.runKeys("review"), 3)
}

// TestScanTriggerNoOn: without on:, a scan trigger is polled every tick
// and its check is not woken by events.
func TestScanTriggerNoOn(t *testing.T) {
	t.Parallel()
	eng, h := newEngineHarness(t, scanEventConfig())
	ctx := t.Context()
	plainChecks := 0
	h.runCheck = func(_ context.Context, cmd string) (CommandRun, error) {
		if cmd == "plain-check" {
			plainChecks++
			return CommandRun{Stdout: "a\n"}, nil
		}
		return CommandRun{Exit: "code 1"}, nil
	}

	eng.Run(ctx, h.cfg)
	eng.Run(ctx, h.cfg)
	eng.Run(ctx, h.cfg)
	assert.Equal(t, 3, plainChecks, "checked every tick")
	assert.Equal(t, []string{"scan:plain:a"}, h.runKeys("plain"))

	dispatchEvent(ctx, eng, h.cfg, pullRequestItem("d1", "review_requested", 5, "feat", "abc"))
	assert.Equal(t, 3, plainChecks, "no on: is not woken by events")
}

// TestTriggerDurationMetric (#1292): each trigger run in Engine.Run records
// a jobshop_trigger_duration_seconds sample named by the trigger, timed on
// the host clock.
func TestTriggerDurationMetric(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		Triggers: map[string]config.Trigger{
			"molasses": {When: config.TriggerWhen{Check: "slow"}, Ticket: &config.TriggerTicket{Title: "m", Pool: "dev"}},
			"quick":    {When: config.TriggerWhen{Check: "fast"}, Ticket: &config.TriggerTicket{Title: "q", Pool: "dev"}},
		},
	}
	eng, h := newEngineHarness(t, cfg)
	metrics, err := telemetry.NewMetrics()
	require.NoError(t, err)
	h.metrics = metrics
	h.runCheck = func(_ context.Context, cmd string) (CommandRun, error) {
		if cmd == "slow" {
			h.clk.Advance(3 * time.Second)
		}
		return CommandRun{Exit: "code 1"}, nil
	}

	slowest := eng.Run(t.Context(), h.cfg)
	assert.Equal(t, Slowest{Name: "molasses", Took: 3 * time.Second}, slowest)

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := rec.Body.String()
	assert.Regexp(t, `jobshop_trigger_duration_seconds_count\{[^}]*trigger="molasses"[^}]*\} 1`, out)
	assert.Regexp(t, `jobshop_trigger_duration_seconds_sum\{[^}]*trigger="molasses"[^}]*\} 3\n`, out)
	assert.Regexp(t, `jobshop_trigger_duration_seconds_count\{[^}]*trigger="quick"[^}]*\} 1`, out)
	assert.Regexp(t, `jobshop_trigger_duration_seconds_sum\{[^}]*trigger="quick"[^}]*\} 0\n`, out)
}

// TestOffTickTimeout (JOB-103): a check that exceeds its timeout reports
// through Host.TimedOut and does not fire.
func TestOffTickTimeout(t *testing.T) {
	t.Parallel()
	tr := config.Trigger{
		When:   config.TriggerWhen{Check: "slow-cmd", CheckTimeout: "5ms"},
		Ticket: &config.TriggerTicket{Title: "never", Pool: "dev"},
	}
	cfg := &config.Config{Triggers: map[string]config.Trigger{"slow-check": tr}}
	eng, h := newEngineHarness(t, cfg)
	h.background = true
	h.runCheck = func(ctx context.Context, _ string) (CommandRun, error) {
		<-ctx.Done()
		return CommandRun{}, ctx.Err()
	}

	fired := false
	h.fire = func(context.Context, *config.Config, string, config.Trigger, string, Event) (domain.Ticket, error) {
		fired = true
		return domain.Ticket{}, nil
	}

	unlock := h.LockTick(t.Context(), "tick", "")
	eng.RunChecked(t.Context(), h.cfg, "slow-check", false, func(ctx context.Context, cfg *config.Config) {
		eng.RunTrigger(ctx, cfg, "slow-check", tr)
	})
	unlock()
	h.wg.Wait()

	assert.False(t, fired)
	h.mu.Lock()
	defer h.mu.Unlock()
	require.Len(t, h.timeouts, 1)
	assert.Equal(t, "check", h.timeouts[0].poller)
	assert.Equal(t, 5*time.Millisecond, h.timeouts[0].timeout)
	assert.Equal(t, []any{"check", "slow-cmd"}, h.timeouts[0].args)
}

func scanFireConfig(maxOpen int) *config.Config {
	return &config.Config{
		Triggers: map[string]config.Trigger{
			"scan": {
				When: config.TriggerWhen{Scan: []config.ScanSignal{
					{Signal: config.SignalReadyUnclaimed, After: "1h"},
					{Signal: config.SignalIssueNoRun, Repo: "acme/widget", Check: "issues"},
				}},
				Run: &config.TriggerRun{
					Workflow: "triage",
					Vars:     map[string]string{"signal": "{{.signal}}", "subject": "{{.subject}}", "detail": "{{.detail}}"},
				},
				Cooldown: "10m",
				MaxRuns:  2,
				MaxOpen:  maxOpen,
			},
		},
	}
}

// TestScanFire covers the run per key, its own-step exclusion from detection,
// cooldown, max_runs and List Why.
func TestScanFire(t *testing.T) {
	t.Parallel()
	eng, h := newEngineHarness(t, scanFireConfig(0))
	ctx := t.Context()
	h.runCheck = func(context.Context, string) (CommandRun, error) {
		return CommandRun{Stdout: "issue-7 no run\n"}, nil
	}

	eng.Run(ctx, h.cfg)
	rs := h.triggerRuns("scan")
	require.Len(t, rs, 1)
	f, err := domain.DecodeFields[domain.RunFields](rs[0])
	require.NoError(t, err)
	assert.Equal(t, "scan:issue_no_run:issue-7", f.Key)
	assert.Equal(t, map[string]string{"signal": "issue_no_run", "subject": "issue-7", "detail": "no run"}, f.Vars)
	assert.True(t, IsScanRun(rs[0]))

	// Its own step sits ready and unclaimed: not a finding of its own.
	h.clk.Advance(2 * time.Hour)
	found, err := eng.Detect(ctx, h.cfg, h.cfg.Triggers["scan"], nil)
	require.NoError(t, err)
	require.Len(t, found, 1)
	assert.Equal(t, "scan:issue_no_run:issue-7", found[0].KeyWith(config.DefaultScanKeyPrefix))

	eng.Run(ctx, h.cfg)
	assert.Len(t, h.triggerRuns("scan"), 1, "open run holds the key")

	h.closeRun(rs[0])
	eng.Run(ctx, h.cfg)
	assert.Len(t, h.triggerRuns("scan"), 1, "cooldown")

	h.clk.Advance(11 * time.Minute)
	eng.Run(ctx, h.cfg)
	rs = h.triggerRuns("scan")
	require.Len(t, rs, 2, "finding still there after cooldown: second run")

	h.closeRun(rs[0])
	h.clk.Advance(11 * time.Minute)
	eng.Run(ctx, h.cfg)
	assert.Len(t, h.triggerRuns("scan"), 2, "max_runs 2")

	infos, err := eng.List(ctx, h.cfg)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.False(t, infos[0].Holds)
	assert.Contains(t, infos[0].Why, "max_runs 2 reached")
}

// TestScanMaxOpen covers both the default DefaultScanMaxOpen cap and a
// configured max_open cap (JOB-93).
func TestScanMaxOpen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		maxOpen int
		want    int
		issues  string
		wantWhy string
	}{
		{name: "default", maxOpen: 0, want: config.DefaultScanMaxOpen, issues: "a\nb\nc\nd\ne\n", wantWhy: "max_open 3"},
		{name: "configured", maxOpen: 5, want: 5, issues: "a\nb\nc\nd\ne\nf\ng\n", wantWhy: "max_open 5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			eng, h := newEngineHarness(t, scanFireConfig(tc.maxOpen))
			ctx := t.Context()
			require.Equal(t, tc.want, h.cfg.Triggers["scan"].ScanMaxOpen())
			h.runCheck = func(context.Context, string) (CommandRun, error) {
				return CommandRun{Stdout: tc.issues}, nil
			}
			eng.Run(ctx, h.cfg)
			eng.Run(ctx, h.cfg)
			assert.Len(t, h.triggerRuns("scan"), tc.want)
			infos, err := eng.List(ctx, h.cfg)
			require.NoError(t, err)
			require.Len(t, infos, 1)
			assert.Contains(t, infos[0].Why, tc.wantWhy)
		})
	}
}

func scanCascadeConfig() *config.Config {
	return &config.Config{
		Triggers: map[string]config.Trigger{
			"a": {
				When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalNeedsHuman, After: "2h"}}},
				Run:  &config.TriggerRun{Workflow: "check-a", Vars: map[string]string{"subject": "{{.subject}}"}},
			},
			"b": {
				When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalNeedsHuman, After: "2h"}}},
				Run:  &config.TriggerRun{Workflow: "check-b", Vars: map[string]string{"subject": "{{.subject}}"}},
			},
		},
	}
}

func scanCheckRuns(t *testing.T, st store.Store) []domain.Ticket {
	t.Helper()
	rs, err := st.List(t.Context(), store.Filter{Kind: domain.KindRun})
	require.NoError(t, err)
	var out []domain.Ticket
	for _, r := range rs {
		if IsScanRun(r) {
			out = append(out, r)
		}
	}
	return out
}

// TestScanNoCascade: a needs_human run gets one signal check across both
// triggers, and that check going needs_human starts no check of its own
// (#704).
func TestScanNoCascade(t *testing.T) {
	t.Parallel()
	eng, h := newEngineHarness(t, scanCascadeConfig())
	ctx := t.Context()

	work := storetest.CreateRun(t, h.st, "work", "w1", nil)
	h.markNeedsHuman(work)
	h.clk.Advance(2*time.Hour + time.Minute)
	eng.Run(ctx, h.cfg)
	cs := scanCheckRuns(t, h.st)
	require.Len(t, cs, 1, "one check per subject across triggers")

	h.markNeedsHuman(cs[0])
	for range 3 {
		h.clk.Advance(5 * time.Hour)
		eng.Run(ctx, h.cfg)
	}
	assert.Len(t, scanCheckRuns(t, h.st), 1, "a needs_human check starts no check, from either trigger")
}

// TestScanOwnInstance (JOB-17): with two pack instances, a needs_human
// run is checked by its own instance's trigger only, and that check
// escalating starts no further check.
func TestScanOwnInstance(t *testing.T) {
	t.Parallel()
	cfg := scanCascadeConfig()
	// work belongs to b's instance; trigger a sorts first and would win the
	// shared scan key without the instance check.
	cfg.Instances = []packpkg.Instance{
		{Path: "a", Workflows: []string{"check-a"}},
		{Path: "b", Workflows: []string{"check-b", "work"}},
	}
	eng, h := newEngineHarness(t, cfg)
	ctx := t.Context()

	work := storetest.CreateRun(t, h.st, "work", "w1", nil)
	h.markNeedsHuman(work)
	for range 3 {
		h.clk.Advance(2*time.Hour + time.Minute)
		eng.Run(ctx, h.cfg)
	}
	cs := scanCheckRuns(t, h.st)
	require.Len(t, cs, 1)
	assert.Equal(t, "b", MetaString(cs[0].Meta, Pack, "name"), "the run's own instance checks it")

	h.markNeedsHuman(cs[0])
	for range 3 {
		h.clk.Advance(5 * time.Hour)
		eng.Run(ctx, h.cfg)
	}
	assert.Len(t, scanCheckRuns(t, h.st), 1, "the check escalating starts no other check")
}

// TestScanLinearIssueBusyRecheck (JOB-26): Engine.Run rechecks each
// linear_issue_no_run finding via Host.LinearIssueBusy just before firing,
// skipping issues that gained a run or errored while keeping the rest.
func TestScanLinearIssueBusyRecheck(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		Triggers: map[string]config.Trigger{
			"scan": {
				When: config.TriggerWhen{Scan: []config.ScanSignal{{Signal: config.SignalLinearIssueNoRun, Team: "ENG"}}},
				Run:  &config.TriggerRun{Workflow: "triage", Vars: map[string]string{"subject": "{{.subject}}"}},
			},
		},
	}
	eng, h := newEngineHarness(t, cfg)
	h.linearFound = func(context.Context, *config.Config, config.ScanSignal) ([]Finding, error) {
		return []Finding{
			{Signal: config.SignalLinearIssueNoRun, Subject: "ENG-1", Detail: "busy now"},
			{Signal: config.SignalLinearIssueNoRun, Subject: "ENG-2", Detail: "ready"},
			{Signal: config.SignalLinearIssueNoRun, Subject: "ENG-3", Detail: "recheck err"},
		}, nil
	}
	var checked []string
	h.linearBusy = func(_ context.Context, key string) (bool, error) {
		checked = append(checked, key)
		switch key {
		case "ENG-1":
			return true, nil
		case "ENG-3":
			return false, errors.New("store hiccup")
		default:
			return false, nil
		}
	}

	eng.Run(t.Context(), h.cfg)
	assert.Equal(t, []string{"ENG-1", "ENG-2", "ENG-3"}, checked)
	assert.Equal(t, []string{"scan:linear_issue_no_run:ENG-2"}, h.runKeys("scan"))
}
