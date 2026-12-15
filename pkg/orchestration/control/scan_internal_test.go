package control

import (
	"encoding/json"
	"fmt"
	"os"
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

func TestScanReadyUnclaimed(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	tk := devTask(t, c, "x")
	mkTicket(t, c, store.NewTicket{Title: "orphan", Pool: "gone"})
	assert.Empty(t, findingKeys(t, c), "fresh ticket")
	clk.advance(30 * time.Minute)
	_, err := store.AddComment(t.Context(), c.store, "admin", tk.ID, "touch")
	require.NoError(t, err)
	clk.advance(50 * time.Minute)
	assert.Empty(t, findingKeys(t, c), "a comment resets the clock")
	clk.advance(11 * time.Minute)
	assert.Equal(t, []string{"scan:ready_unclaimed:" + tk.ID}, findingKeys(t, c), "orphans are not ready_unclaimed")
}

func TestScanReadyUnclaimedSinceUnblock(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	blocked := func() (domain.Ticket, domain.Ticket) {
		step := devTask(t, c, "step")
		b := mkTicket(t, c, store.NewTicket{Title: "blocker"})
		require.NoError(t, store.AddEdge(ctx, c.store, "admin", domain.Edge{From: step.ID, To: b.ID, Kind: domain.EdgeBlocks}))
		return step, b
	}
	// Blocker closed 2h ago: the step is idle.
	old, ob := blocked()
	mustClose(t, c, "admin", ob.ID, "done")
	// Created 2h ago, blocker closes 1m ago: not idle.
	fresh, fb := blocked()
	clk.advance(2*time.Hour - time.Minute)
	mustClose(t, c, "admin", fb.ID, "done")
	clk.advance(time.Minute)
	keys := findingKeys(t, c)
	assert.Contains(t, keys, "scan:ready_unclaimed:"+old.ID)
	assert.NotContains(t, keys, "scan:ready_unclaimed:"+fresh.ID)
}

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

func TestScanStepAndSession(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	res, err := c.startRun(t.Context(), c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "work", Vars: map[string]string{"n": "1"}, Key: "w1"}, nil)
	require.NoError(t, err)
	steps := res.(rpc.RunResult).Steps
	sess := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Fields: json.RawMessage(`{"agent":"fake"}`)})
	mustClaim(t, c, steps[0].ID, sess.ID)

	clk.advance(31 * time.Minute)
	assert.Equal(t, []string{"scan:session_silent:" + sess.ID}, findingKeys(t, c), "no journal yet")

	// Journal output resets session_silent; the step still ages.
	sd := c.root.SessionDir(sess.ID)
	require.NoError(t, os.MkdirAll(sd, 0o700))
	line := fmt.Sprintf(`{"seq":1,"t":%d}`+"\n", clk.now().UnixMilli())
	testutil.WriteText(t, filepath.Join(sd, host.JournalFile), line)
	clk.advance(28 * time.Minute)
	assert.Empty(t, findingKeys(t, c))
	clk.advance(3 * time.Minute)
	assert.ElementsMatch(t, []string{"scan:step_idle:" + steps[0].ID, "scan:session_silent:" + sess.ID}, findingKeys(t, c))
}

func TestScanNeedsHumanAndBlocked(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	res, err := c.startRun(t.Context(), c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "work", Vars: map[string]string{"n": "1"}}, nil)
	require.NoError(t, err)
	run := res.(rpc.RunResult).Run
	f, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	_, err = c.setRunState(t.Context(), "controller", run, f, domain.RunNeedsHuman, "")
	require.NoError(t, err)
	mustClose(t, c, "admin", res.(rpc.RunResult).Steps[0].ID, "failed")
	// An escalation ticket is covered by its run.
	mkTicket(t, c, store.NewTicket{Title: "Escalate", Labels: []string{"needs-human"}, Meta: json.RawMessage(`{"run":{"id":"` + run.ID + `"}}`)})
	nh := mkTicket(t, c, store.NewTicket{Title: "waits", Pool: "plan", Labels: []string{"needs-human"}, DeferUntil: clk.now().Add(5 * time.Hour)})
	bl := mkTicket(t, c, store.NewTicket{Title: "blocked", Pool: "plan", Labels: []string{"blocked"}, DeferUntil: clk.now().Add(5 * time.Hour)})

	clk.advance(2*time.Hour + time.Minute)
	assert.Equal(t, []string{"scan:needs_human:" + run.ID}, findingKeys(t, c), "deferred tickets wait from their defer time")
	clk.advance(5 * time.Hour)
	assert.ElementsMatch(t, []string{"scan:needs_human:" + run.ID, "scan:needs_human:" + nh.ID, "scan:blocked:" + bl.ID}, findingKeys(t, c))
}

func TestScanCheckSignal(t *testing.T) {
	t.Parallel()
	c, _, dir := scanController(t)
	assert.Empty(t, findingKeys(t, c), "check fails without the file: no finding")
	testutil.WriteText(t, filepath.Join(dir, "issues"), "issue-7 open, no run\n\nissue-9\n")
	found, err := c.triggerEngine().Detect(t.Context(), c.config(), c.config().Triggers["scan"], nil)
	require.NoError(t, err)
	require.Len(t, found, 2)
	assert.Equal(t, triggers.Finding{Signal: "issue_no_run", Subject: "issue-7", Detail: "open, no run"}, found[0])
	assert.Equal(t, "issue-9", found[1].Subject)

	// An issue with an open run in the same repo (meta.github) is not a
	// finding; the same number in another repo still is (#183).
	testutil.WriteText(t, filepath.Join(dir, "issues"), "#12\n13\n")
	mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`), Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":12}}`)})
	mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "r2", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`), Meta: json.RawMessage(`{"github":{"repo":"other/repo","issue":13}}`)})
	assert.Equal(t, []string{"scan:issue_no_run:13"}, findingKeys(t, c))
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

func TestScanConfig(t *testing.T) {
	t.Parallel()
	base := `projects: {js: {}}
agents: {a: {command: x}}
pools: {plan: {agent: a, dir: /w}}
workflows:
  sc:
    vars: [s]
    steps: [{id: x, pool: plan, title: t, prompt: p}]
triggers:
  st:
`
	for name, tc := range map[string]struct{ yaml, err string }{
		"ok":                {"    when: {scan: [{signal: blocked, after: 1h}, {signal: x, check: 'true'}]}\n    run: {workflow: sc, vars: {s: '{{.subject}}'}}\n", ""},
		"no after":          {"    when: {scan: [{signal: blocked}]}\n    run: {workflow: sc, vars: {s: x}}\n", "needs after"},
		"no check":          {"    when: {scan: [{signal: pr_unmerged, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}}\n", "needs a check"},
		"check":             {"    when: {scan: [{signal: blocked, after: 1h, check: 'true'}]}\n    run: {workflow: sc, vars: {s: x}}\n", "takes no check"},
		"ticket":            {"    when: {scan: [{signal: blocked, after: 1h}]}\n    ticket: {title: x}\n", "needs run"},
		"key":               {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}, key: 'pr-{{.subject}}'}\n", ""},
		"bad key":           {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}, key: '{{.check_output}}'}\n", "key uses"},
		"key_prefix":        {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}, key_prefix: review}\n", ""},
		"bad key_prefix":    {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}, key_prefix: 'Review:'}\n", "key_prefix must match"},
		"key and prefix":    {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}, key: k, key_prefix: review}\n", "not both"},
		"prefix no finding": {"    when: {cron: '0 6 * * *'}\n    run: {workflow: sc, vars: {s: x}, key_prefix: review}\n", "key_prefix needs when.scan"},
		"bad var":           {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: '{{.check_output}}'}}\n", "only"},
		"mixed":             {"    when: {ready_below: 1, scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}}\n", "no other condition"},
		"max_runs":          {"    when: {cron: '0 6 * * *'}\n    ticket: {title: x}\n    max_runs: 2\n", "max_runs needs"},
		"max_open":          {"    when: {cron: '0 6 * * *'}\n    ticket: {title: x}\n    max_open: 2\n", "max_open needs"},
		"max_open < 0":      {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}}\n    max_open: -1\n", "max_open must be"},
		"max_open ok":       {"    when: {scan: [{signal: blocked, after: 1h}]}\n    run: {workflow: sc, vars: {s: x}}\n    max_open: 8\n", ""},
		"duplicated":        {"    when: {scan: [{signal: blocked, after: 1h}, {signal: blocked, after: 2h}]}\n    run: {workflow: sc, vars: {s: x}}\n", "twice"},
		"on":                {"    on: [{github: {event: pull_request}}]\n    fallback: 15m\n    when: {scan: [{signal: x, check: 'gh pr view {{.event.pr}}'}]}\n    run: {workflow: sc, vars: {s: x}}\n", ""},
		"on bad fallback":   {"    on: [{github: {event: pull_request}}]\n    fallback: soon\n    when: {scan: [{signal: x, check: 'true'}]}\n    run: {workflow: sc, vars: {s: x}}\n", "fallback"},
		"on bad source":     {"    on: [{}]\n    when: {scan: [{signal: x, check: 'true'}]}\n    run: {workflow: sc, vars: {s: x}}\n", "exactly one"},
		"on check var":      {"    on: [{github: {event: pull_request}}]\n    when: {scan: [{signal: x, check: 'echo {{.subject}}'}]}\n    run: {workflow: sc, vars: {s: x}}\n", "only"},
	} {
		_, err := config.Parse([]byte(base + tc.yaml))
		if tc.err == "" {
			assert.NoError(t, err, name)
		} else if assert.Error(t, err, name) {
			assert.Contains(t, err.Error(), tc.err, name)
		}
	}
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
