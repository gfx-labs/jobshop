package control

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func loadConfig(t *testing.T, root config.Root) *config.Config {
	t.Helper()
	cfg, err := config.Load(root)
	require.NoError(t, err)
	return cfg
}

func (c *Controller) reload() error { return c.reloadWith(c.ctx, "", nil) }

func newLiveConfig(cfg *config.Config, roots ...config.Root) (*liveConfig, error) {
	root := config.Root{Dir: "."}
	if len(roots) > 0 {
		root = roots[0]
	}
	return prepareConfig(cfg, root)
}

func installConfig(t *testing.T, c *Controller, cfg *config.Config) {
	t.Helper()
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	c.live.Store(lc)
}

// fixtureController opens the real store without starting the supervisor.
func fixtureController(t *testing.T, root config.Root, cfg *config.Config, clk *scanClock, events *eventstream.Hub) *Controller {
	t.Helper()
	opt := sqlite.Options{Prefix: func(p string) string { return p }}
	c := &Controller{
		root:   root,
		live:   new(atomic.Pointer[liveConfig]),
		ctx:    t.Context(),
		log:    slog.New(slog.DiscardHandler),
		events: events,
	}
	installConfig(t, c, cfg)
	if clk != nil {
		opt.Now = clk.now
		c.opt.Clock = clk
	}
	if events != nil {
		opt.OnCommit = events.Kick
	}
	st, err := sqlite.Open(t.Context(), filepath.Join(root.Dir, "db"), opt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	c.store = st
	return c
}

func testMetrics(t *testing.T) *telemetry.Metrics {
	t.Helper()
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	return m
}

func mkTicket(t *testing.T, c *Controller, nt store.NewTicket) domain.Ticket {
	t.Helper()
	if nt.Project == "" {
		nt.Project = "js"
	}
	if nt.Kind == "" {
		nt.Kind = domain.KindTask
	}
	tk, err := store.Create(t.Context(), c.store, "admin", nt)
	require.NoError(t, err)
	return tk
}

func mustGet(t *testing.T, c *Controller, id string) domain.Ticket {
	t.Helper()
	tk, err := c.store.Get(t.Context(), id)
	require.NoError(t, err)
	return tk
}

func mustList(t *testing.T, c *Controller, f store.Filter) []domain.Ticket {
	t.Helper()
	tickets, err := c.store.List(t.Context(), f)
	require.NoError(t, err)
	return tickets
}

func mustComments(t *testing.T, c *Controller, id string) []domain.Comment {
	t.Helper()
	comments, err := store.Comments(t.Context(), c.store, id)
	require.NoError(t, err)
	return comments
}

func mustChildren(t *testing.T, c *Controller, id string) []domain.Ticket {
	t.Helper()
	children, err := store.Children(t.Context(), c.store, id)
	require.NoError(t, err)
	return children
}

func mustClaim(t *testing.T, c *Controller, id, holder string) {
	t.Helper()
	_, _, err := c.store.Claim(t.Context(), id, holder, time.Hour)
	require.NoError(t, err)
}

func mustClose(t *testing.T, c *Controller, actor, id, resolution string) {
	t.Helper()
	_, err := store.Close(t.Context(), c.store, actor, id, nil, resolution)
	require.NoError(t, err)
}

func devTask(t *testing.T, c *Controller, title string) domain.Ticket {
	t.Helper()
	return mkTicket(t, c, store.NewTicket{Title: title, Pool: "dev"})
}

func fakeAgentSession(t *testing.T, c *Controller) domain.Ticket {
	t.Helper()
	return mkTicket(t, c, store.NewTicket{
		Kind:   domain.KindSession,
		Pool:   "dev",
		Fields: json.RawMessage(`{"agent":"fake"}`),
	})
}

// A GitHub token shape the default gitleaks rules detect, split so the
// literal is not a token in this file.
const fakeGHToken = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"

const (
	baseYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
`
	baseDevPlanYAML = baseYAML + "  plan: {agent: fake, dir: %[1]q}\n"
)

const rulesBase = "projects:\n  js: {}\nagents:\n  fake:\n    command: x\npools:\n" +
	"  dev:\n    agent: fake\n    dir: /tmp\n    prompt: POOL-DEV\n" +
	"  plan:\n    agent: fake\n    dir: /tmp\n    prompt: POOL-PLAN\n" +
	"  chat:\n    agent: fake\n    dir: /tmp\n    type: chat\n    prompt: POOL-CHAT\n"

func rulesController(t *testing.T, cfgYAML string) (*Controller, *lockedBuf) {
	t.Helper()
	dir := t.TempDir()
	root := config.Root{Dir: dir}
	testutil.WriteText(t, filepath.Join(dir, config.FileName), cfgYAML)
	c := fixtureController(t, root, loadConfig(t, root), nil, nil)
	logs := &lockedBuf{}
	c.log = slog.New(slog.NewTextHandler(logs, nil))
	return c, logs
}

// setConfig swaps c's config for cfgYAML, as a reload would.
func setConfig(t *testing.T, c *Controller, cfgYAML string) {
	t.Helper()
	testutil.WriteText(t, c.root.Config(), cfgYAML)
	installConfig(t, c, loadConfig(t, c.root))
}

const scanYAML = baseDevPlanYAML + `workflows:
  triage:
    vars: [signal, subject, detail]
    escalate_pool: plan
    steps:
      - {id: diagnose, pool: plan, retries: 1, title: "Finding {{.signal}} {{.subject}}", prompt: "Check {{.subject}}: {{.detail}}"}
  work:
    vars: [n]
    issue: n
    repo: acme/widget
    steps:
      - {id: a, pool: dev, retries: 1, title: "A {{.n}}", prompt: a}
      - {id: b, pool: dev, title: "B {{.n}}", prompt: b}
triggers:
  scan:
    when:
      scan:
        - {signal: ready_unclaimed, after: 1h}
        - {signal: pool_quarantined}
        - {signal: step_idle, after: 1h}
        - {signal: session_silent, after: 30m}
        - {signal: needs_human, after: 2h}
        - {signal: blocked, after: 1h}
        - {signal: issue_no_run, repo: acme/widget, check: "cat %[1]s/issues"}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
    cooldown: 10m
    max_runs: 2
`

// scanClock is a clock.Fake with the lower-case helpers these tests use.
type scanClock struct{ *clock.Fake }

func newScanClock(t time.Time) *scanClock { return &scanClock{clock.NewFake(t)} }

func defaultClock() *scanClock { return newScanClock(time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC)) }

func (c *scanClock) now() time.Time { return c.Now() }

func (c *scanClock) advance(d time.Duration) { c.Advance(d) }

// scanController builds a controller without serving: the test calls the
// finding functions directly with a fake clock.
func scanController(t *testing.T) (*Controller, *scanClock, string) {
	t.Helper()
	return scanControllerYAML(t, scanYAML)
}

// scanControllerYAML is scanController with a config whose %[1]s is
// the temp dir.
func scanControllerYAML(t *testing.T, yaml string) (*Controller, *scanClock, string) {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteFile(t, filepath.Join(dir, config.FileName), fmt.Appendf(nil, yaml, dir), 0o600)
	root := config.Root{Dir: dir}
	clk := defaultClock()
	c := fixtureController(t, root, loadConfig(t, root), clk, nil)
	return c, clk, dir
}

func findingKeys(t *testing.T, c *Controller) []string {
	t.Helper()
	found, err := c.triggerEngine().Detect(t.Context(), c.config(), c.config().Triggers["scan"], nil)
	require.NoError(t, err)
	var out []string
	for _, s := range found {
		out = append(out, s.KeyWith(config.DefaultScanKeyPrefix))
	}
	return out
}

// lockedBuf is a log sink written from off-tick goroutines.
type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// offTickController is a finding controller that runs calls outside the
// tick as Run sets it up (JOB-103), logging to log, with metrics.
func offTickController(t *testing.T, yaml string, log io.Writer) (*Controller, *scanClock, string) {
	t.Helper()
	c, clk, dir := scanControllerYAML(t, yaml)
	c.root.Dir = dir
	c.log = slog.New(slog.NewTextHandler(log, nil))
	c.metrics = testMetrics(t)
	c.backgroundChecks = true
	c.offWake = make(chan struct{}, 1)
	t.Cleanup(c.wg.Wait)
	return c, clk, dir
}

// testTriggerPass runs the trigger step of a tick under the tick lock, as
// tick does.
func (c *Controller) testTriggerPass(t *testing.T) {
	t.Helper()
	unlock := c.tickMu.Acquire(t.Context(), c.metrics, "tick", "")
	defer unlock()
	c.runTriggers(t.Context(), c.config())
}

func sign(secret string, b []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(b)
	return hex.EncodeToString(m.Sum(nil))
}

func hookSignature(secret, body []byte) string {
	return "sha256=" + sign(string(secret), body)
}

// signedHookServer serves a URL hook endpoint that verifies X-Jobshop-Signature-256
// against secret and replies with respBody (or delegates to onOK if non-nil).
func signedHookServer(t *testing.T, secret []byte, respBody string, onOK func(http.ResponseWriter, *http.Request) bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !hmac.Equal([]byte(r.Header.Get("X-Jobshop-Signature-256")), []byte(hookSignature(secret, body))) {
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		if onOK != nil && onOK(w, r) {
			return
		}
		_, _ = io.WriteString(w, respBody)
	}))
	t.Cleanup(srv.Close)
	return srv
}
