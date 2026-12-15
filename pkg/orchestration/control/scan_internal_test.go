package control

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

const scanYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
workflows:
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
	clk := newScanClock(time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC))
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

// Pure signal detection tests (ready_unclaimed, step_idle, session_silent,
// needs_human, blocked, issue_no_run) live in pkg/orchestration/triggers.

func TestScanPoolQuarantined(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	assert.Empty(t, findingKeys(t, c))
	for range scaleplan.PoolCrashLimit {
		c.poolCrashed("dev", "")
	}
	assert.Equal(t, []string{"scan:pool_quarantined:dev@20261102T081500Z"}, findingKeys(t, c))
}

// TestPoolPauseNamesSpawnError (JOB-27): a crash-loop pause carries the
// last session error and the failed preflight checks into attention and
// the finding detail.
func TestPoolPauseNamesSpawnError(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, strings.Replace(scanYAML, "dev: {agent: fake, dir: %[1]q}",
		"dev: {agent: fake, dir: %[1]q, sandbox: {backend: bubblewrap, network: pasta}}", 1))
	c.opt.Preflight = func(host.Spec, ...host.PreflightOption) (host.PreflightReport, error) {
		return host.PreflightReport{Checks: []host.PreflightCheck{
			{Name: "sandbox.bwrap", OK: true},
			{Name: "network.nft", Reason: "nft not found", Hint: "install nftables"},
		}}, nil
	}
	spawnErr := `sandbox: deny: exec: "nft": executable file not found`
	for range scaleplan.PoolCrashLimit {
		c.poolCrashed("dev", spawnErr)
	}
	found, err := c.triggerEngine().Detect(t.Context(), c.config(), c.config().Triggers["scan"], nil)
	require.NoError(t, err)
	require.Len(t, found, 1)
	assert.Contains(t, found[0].Detail, spawnErr)
	assert.Contains(t, found[0].Detail, "FAIL network.nft: nft not found")
	assert.Contains(t, found[0].Detail, "fix: install nftables")
	assert.NotContains(t, found[0].Detail, "sandbox.bwrap", "passing checks are left out")

	items, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	var pool []rpc.AttentionItem
	for _, it := range items {
		if it.Kind == rpc.AttentionPool {
			pool = append(pool, it)
		}
	}
	require.Len(t, pool, 1)
	assert.Equal(t, "dev", pool[0].ID)
	assert.Contains(t, pool[0].Title, spawnErr)
	assert.Contains(t, pool[0].Summary, spawnErr)

	c.sched.Unquarantine("dev")
	items, err = c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	for _, it := range items {
		assert.NotEqual(t, rpc.AttentionPool, it.Kind)
	}
}

func triageRuns(t *testing.T, c *Controller) []domain.Ticket {
	t.Helper()
	rs := mustList(t, c, store.Filter{Kind: domain.KindRun, Order: store.OrderNewest})
	var out []domain.Ticket
	for _, r := range rs {
		if f, _ := domain.DecodeFields[domain.RunFields](r); f.Workflow == "triage" {
			out = append(out, r)
		}
	}
	return out
}

// TestScanFire covers the run per key, its exclusion from detection,
// cooldown and max_runs.
func TestScanFire(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanController(t)
	testutil.WriteText(t, filepath.Join(dir, "issues"), "issue-7 no run\n")
	c.runTriggers(t.Context(), c.config())
	rs := triageRuns(t, c)
	require.Len(t, rs, 1)
	f, err := domain.DecodeFields[domain.RunFields](rs[0])
	require.NoError(t, err)
	assert.Equal(t, "scan:issue_no_run:issue-7", f.Key)
	assert.Equal(t, map[string]string{"signal": "issue_no_run", "subject": "issue-7", "detail": "no run"}, f.Vars)
	steps := mustChildren(t, c, rs[0].ID)
	assert.Equal(t, "Finding issue_no_run issue-7", steps[0].Title)

	// Its own step sits ready and unclaimed: not a finding of its own.
	clk.advance(2 * time.Hour)
	assert.Equal(t, []string{"scan:issue_no_run:issue-7"}, findingKeys(t, c))
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triageRuns(t, c), 1, "open run holds the key")

	closeRun := func() {
		mustClose(t, c, "admin", steps[0].ID, "done")
		c.completeRun(t.Context(), rs[0].ID)
	}
	closeRun()
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triageRuns(t, c), 1, "cooldown")
	clk.advance(11 * time.Minute)
	c.runTriggers(t.Context(), c.config())
	rs = triageRuns(t, c)
	require.Len(t, rs, 2, "finding still there after cooldown: second run")
	steps = mustChildren(t, c, rs[0].ID)
	closeRun()
	clk.advance(11 * time.Minute)
	c.runTriggers(t.Context(), c.config())
	assert.Len(t, triageRuns(t, c), 2, "max_runs 2")

	var infos []rpc.TriggerInfo
	res, err := c.triggerList(t.Context(), scope{admin: true}, struct{}{})
	require.NoError(t, err)
	infos = res.([]rpc.TriggerInfo)
	require.Len(t, infos, 1)
	assert.False(t, infos[0].Holds)
	assert.Contains(t, infos[0].Why, "max_runs 2 reached")
}

func TestScanMaxOpen(t *testing.T) {
	t.Parallel()
	c, _, dir := scanController(t)
	testutil.WriteText(t, filepath.Join(dir, "issues"), "a\nb\nc\nd\ne\n")
	c.runTriggers(t.Context(), c.config())
	c.runTriggers(t.Context(), c.config())
	rs := mustList(t, c, store.Filter{Kind: domain.KindRun, Order: store.OrderNewest})
	assert.Len(t, rs, config.DefaultScanMaxOpen)
	infos, err := c.triggerList(t.Context(), scope{admin: true}, struct{}{})
	require.NoError(t, err)
	assert.Contains(t, infos.([]rpc.TriggerInfo)[0].Why, "max_open 3")
}

// max_open raises the cap so a backlog is not held behind a few slow
// runs (JOB-93).
func TestScanMaxOpenConfigured(t *testing.T) {
	t.Parallel()
	c, _, dir := scanControllerYAML(t, strings.Replace(scanYAML, "    max_runs: 2\n", "    max_runs: 2\n    max_open: 5\n", 1))
	require.Equal(t, 5, c.config().Triggers["scan"].ScanMaxOpen())
	testutil.WriteText(t, filepath.Join(dir, "issues"), "a\nb\nc\nd\ne\nf\ng\n")
	c.runTriggers(t.Context(), c.config())
	c.runTriggers(t.Context(), c.config())
	rs := mustList(t, c, store.Filter{Kind: domain.KindRun, Order: store.OrderNewest})
	assert.Len(t, rs, 5)
}

// Two packs' scan triggers watch needs_human with their own workflows.
const scanCascadeYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
workflows:
  check-a:
    vars: [subject]
    steps: [{id: diagnose, pool: plan, retries: 0, title: "A {{.subject}}", prompt: p}]
  check-b:
    vars: [subject]
    steps: [{id: diagnose, pool: plan, retries: 0, title: "B {{.subject}}", prompt: p}]
  work:
    vars: [n]
    steps: [{id: a, pool: dev, retries: 0, title: "W {{.n}}", prompt: a}]
triggers:
  a:
    when: {scan: [{signal: needs_human, after: 2h}]}
    run: {workflow: check-a, vars: {subject: "{{.subject}}"}}
  b:
    when: {scan: [{signal: needs_human, after: 2h}]}
    run: {workflow: check-b, vars: {subject: "{{.subject}}"}}
`

func failScanStep(t *testing.T, c *Controller, step domain.Ticket) {
	t.Helper()
	mustClose(t, c, "admin", step.ID, "failed")
	require.True(t, c.escalateRun(t.Context(), c.config(), step.ParentID))
}

func escalateWork(t *testing.T, c *Controller) {
	t.Helper()
	ctx := t.Context()
	res, err := c.startRun(ctx, c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "work", Vars: map[string]string{"n": "1"}}, nil)
	require.NoError(t, err)
	failScanStep(t, c, res.(rpc.RunResult).Steps[0])
}

func scanChecks(t *testing.T, c *Controller) []domain.Ticket {
	t.Helper()
	rs := mustList(t, c, store.Filter{Kind: domain.KindRun})
	var out []domain.Ticket
	for _, r := range rs {
		if triggers.IsScanRun(r) {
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
	c, clk, _ := scanControllerYAML(t, scanCascadeYAML)
	escalateWork(t, c)
	clk.advance(2*time.Hour + time.Minute)
	c.runTriggers(t.Context(), c.config())
	cs := scanChecks(t, c)
	require.Len(t, cs, 1, "one check per subject across triggers")

	steps := mustChildren(t, c, cs[0].ID)
	failScanStep(t, c, steps[0])
	for range 3 {
		clk.advance(5 * time.Hour)
		c.runTriggers(t.Context(), c.config())
	}
	assert.Len(t, scanChecks(t, c), 1, "a needs_human check starts no check, from either trigger")
}

// TestScanOwnInstance (JOB-17): with two pack instances, a needs_human
// run is checked by its own instance's trigger only, and that check
// escalating starts no further check.
func TestScanOwnInstance(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanControllerYAML(t, scanCascadeYAML)
	cfg := *c.config()
	// work belongs to b's instance; trigger a sorts first and would win the
	// shared scan key without the instance check.
	cfg.Instances = []packpkg.Instance{{Path: "a", Workflows: []string{"check-a"}}, {Path: "b", Workflows: []string{"check-b", "work"}}}
	installConfig(t, c, &cfg)
	escalateWork(t, c)
	for range 3 {
		clk.advance(2*time.Hour + time.Minute)
		c.runTriggers(t.Context(), c.config())
	}
	cs := scanChecks(t, c)
	require.Len(t, cs, 1)
	assert.Equal(t, "b", metaString(cs[0].Meta, triggerPack, "name"), "the run's own instance checks it")

	steps := mustChildren(t, c, cs[0].ID)
	failScanStep(t, c, steps[0])
	for range 3 {
		clk.advance(5 * time.Hour)
		c.runTriggers(t.Context(), c.config())
	}
	assert.Len(t, scanChecks(t, c), 1, "the check escalating starts no other check")
}
