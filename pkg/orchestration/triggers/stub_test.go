package triggers

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

var _ Host = (*stubHost)(nil)

type timeoutRecord struct {
	poller  string
	timeout time.Duration
	args    []any
}

// stubHost is a composable Host fake with zero-value safe defaults for every
// Host and Signals method.
type stubHost struct {
	t          *testing.T
	st         store.Store
	clk        *clock.Fake
	now        func() time.Time
	cfg        *config.Config
	background bool
	wg         sync.WaitGroup
	tickMu     sync.Mutex
	metrics    *telemetry.Metrics
	journalAt  map[string]time.Time

	journalAtFn func(session string) time.Time
	runCheck    func(ctx context.Context, cmd string) (CommandRun, error)
	fire        func(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev Event) (domain.Ticket, error)
	linearFound func(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]Finding, error)
	linearBusy  func(ctx context.Context, key string) (bool, error)

	mu       sync.Mutex
	timeouts []timeoutRecord
}

func defaultTestConfig(cfg *config.Config) *config.Config {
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
	return cfg
}

func newTestHarness(t *testing.T, cfg *config.Config) (*Engine, *stubHost) {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	h := &stubHost{
		t:         t,
		st:        st,
		clk:       clk,
		cfg:       defaultTestConfig(cfg),
		journalAt: map[string]time.Time{},
	}
	t.Cleanup(h.wg.Wait)
	return New(h), h
}

func (h *stubHost) Config() *config.Config { return h.cfg }

func (h *stubHost) Now() time.Time {
	if h.now != nil {
		return h.now()
	}
	if h.clk != nil {
		return h.clk.Now()
	}
	return time.Time{}
}

func (h *stubHost) Started() time.Time { return sqlitetest.DefaultTime }
func (h *stubHost) Log() *slog.Logger  { return testutil.DiscardLog() }
func (h *stubHost) Store() store.Store { return h.st }
func (h *stubHost) Background() bool   { return h.background }

func (h *stubHost) Context() context.Context {
	if h.t != nil {
		return h.t.Context()
	}
	return context.Background()
}

func (h *stubHost) Go(fn func())   { h.wg.Go(fn) }
func (h *stubHost) Draining() bool { return false }

func (h *stubHost) TriggerTook(ctx context.Context, name string, took time.Duration) {
	if h.metrics != nil {
		h.metrics.RecordTrigger(ctx, name, took)
	}
}

func (h *stubHost) LockTick(context.Context, string, string) func() {
	h.tickMu.Lock()
	return h.tickMu.Unlock
}

func (h *stubHost) RootSpan(ctx context.Context, _ string, _ ...attribute.KeyValue) (context.Context, trace.Span) {
	return ctx, trace.SpanFromContext(ctx)
}

func (h *stubHost) TimedOut(poller string, timeout time.Duration, args ...any) {
	h.mu.Lock()
	h.timeouts = append(h.timeouts, timeoutRecord{poller: poller, timeout: timeout, args: args})
	h.mu.Unlock()
}

func (h *stubHost) RunCheck(ctx context.Context, cmd string) (CommandRun, error) {
	if h.runCheck == nil {
		return CommandRun{Exit: "code 1"}, nil
	}
	return h.runCheck(ctx, cmd)
}

func (h *stubHost) Hooks() Callbacks { return nil }
func (h *stubHost) KickHooks()       {}
func (h *stubHost) EditsHold(context.Context, config.EditsWhen, time.Time) (string, error) {
	return "", nil
}

func (h *stubHost) Fire(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev Event) (domain.Ticket, error) {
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

func (h *stubHost) FireFinding(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, s Finding) (domain.Ticket, bool, error) {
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

func (h *stubHost) QuarantinedPools(*config.Config) []Finding { return nil }

func (h *stubHost) JournalAt(session string) time.Time {
	if h.journalAtFn != nil {
		return h.journalAtFn(session)
	}
	return h.journalAt[session]
}

func (h *stubHost) WaitsOnQuestion(context.Context, domain.Ticket) bool { return false }

func (h *stubHost) ResourceWaits(context.Context, time.Time, time.Duration) ([]Finding, error) {
	return nil, nil
}

func (h *stubHost) Ingest(context.Context, *config.Config, string) ([]Finding, error) {
	return nil, nil
}

func (h *stubHost) LinearIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]Finding, error) {
	if h.linearFound == nil {
		return nil, nil
	}
	return h.linearFound(ctx, cfg, sig)
}

func (h *stubHost) LinearIssueBusy(ctx context.Context, key string) (bool, error) {
	if h.linearBusy == nil {
		return false, nil
	}
	return h.linearBusy(ctx, key)
}

func (h *stubHost) AzDOIssues(context.Context, *config.Config, config.ScanSignal) ([]Finding, error) {
	return nil, nil
}

func (h *stubHost) AzDOIssueBusy(context.Context, string, string) (bool, error) {
	return false, nil
}

func (h *stubHost) Script(context.Context, *config.Config, string, string, time.Duration, map[string]any) (map[string]any, error) {
	return nil, nil
}

func (h *stubHost) triggerRuns(name string) []domain.Ticket {
	h.t.Helper()
	rs, err := h.st.List(h.t.Context(), store.Filter{
		Kind: domain.KindRun, MetaPack: Pack, MetaKey: "name", MetaValue: name, Order: store.OrderNewest,
	})
	require.NoError(h.t, err)
	return rs
}

func (h *stubHost) runKeys(name string) []string {
	h.t.Helper()
	var keys []string
	for _, r := range h.triggerRuns(name) {
		f, err := domain.DecodeFields[domain.RunFields](r)
		require.NoError(h.t, err)
		keys = append(keys, f.Key)
	}
	return keys
}

func (h *stubHost) closeRun(r domain.Ticket) {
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

func (h *stubHost) markNeedsHuman(r domain.Ticket) {
	h.t.Helper()
	f, err := domain.DecodeFields[domain.RunFields](r)
	require.NoError(h.t, err)
	f.State = domain.RunNeedsHuman
	raw, err := json.Marshal(f)
	require.NoError(h.t, err)
	_, err = h.st.Update(h.t.Context(), "controller", r.ID, store.Update{Fields: raw})
	require.NoError(h.t, err)
}

// listSpy records the filter of every List.
type listSpy struct {
	store.Store
	lists []store.Filter
}

func (l *listSpy) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	l.lists = append(l.lists, f)
	return l.Store.List(ctx, f)
}
