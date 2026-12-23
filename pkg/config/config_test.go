package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// MustParseConfig loads a valid YAML fixture for config and config_test.
func MustParseConfig(t *testing.T, text string) *Config {
	t.Helper()
	c, err := Parse([]byte(text))
	require.NoError(t, err)
	return c
}

const poolBase = hostBase + "pools:\n  p:\n    agent: a\n    dir: /w\n"

const poolsYAML = `
projects:
  js: {}
agents:
  claude:
    command: claude-acp
    args: [--fast, -v]
    env:
      FOO: bar
pools:
  main:
    agent: claude
    max_sessions: 3
    repo: /src/jobshop
    ref: origin/master
    idle_timeout: 10m
    turn_timeout: 1h
  local:
    project: js
    agent: claude
    dir: /work
`

func TestParsePools(t *testing.T) {
	c := MustParseConfig(t, poolsYAML)

	assert.Equal(t, Agent{
		Command: "claude-acp",
		Args:    []string{"--fast", "-v"},
		Env:     map[string]string{"FOO": "bar"},
	}, c.Agents["claude"])
	assert.Equal(t, Pool{
		Project:     "js",
		Agent:       "claude",
		MaxSessions: 3,
		Repo:        "/src/jobshop",
		Ref:         "origin/master",
		IdleTimeout: "10m",
		TurnTimeout: "1h",
	}, c.Pools["main"], "project defaults to default_project")
	assert.Equal(t, Pool{Project: "js", Agent: "claude", Dir: "/work"}, c.Pools["local"])
}

// TestUnknownAdminMethod: a method this binary does not know is dropped
// with a warning, so a newer pack or last good config still loads (#325).
func TestUnknownAdminMethod(t *testing.T) {
	c := MustParseConfig(t, poolBase+"    admin: [shutdown, session-list]\n")
	assert.Equal(t, []string{"session-list"}, c.Pools["p"].Admin)
	require.Len(t, c.Warnings, 1)
	assert.Contains(t, c.Warnings[0], `admin method "shutdown" is unknown`)
	assert.False(t, c.Pools["p"].Allows("shutdown"))
}

func TestParseErrors(t *testing.T) {
	base := hostBase
	tests := []struct {
		name, yaml, want string
	}{
		{"unknown agent", base + "pools:\n  p:\n    agent: nope\n    dir: /w\n", `unknown agent "nope"`},
		{"unknown project", base + "pools:\n  p:\n    project: zz\n    agent: a\n    dir: /w\n", `unknown project "zz"`},
		{"no dir or repo", base + "pools:\n  p:\n    agent: a\n", "set dir or repo"},
		{"unknown top key", base + "bogus: 1\n", "bogus"},
		{"unknown pool key", base + "pools:\n  p:\n    agent: a\n    dir: /w\n    extra: 1\n", "extra"},
		{"unknown agent key", "agents:\n  a:\n    command: x\n    cmd: y\n", "cmd"},
		{"bad timeout", base + "pools:\n  p:\n    agent: a\n    dir: /w\n    idle_timeout: soon\n", "idle_timeout"},
		{"unknown telemetry key", base + "telemetry:\n  metrics: x\n", "metrics"},
		{"bad victorialogs url", base + "journal:\n  victorialogs: {url: \"127.0.0.1:9428\"}\n", "journal.victorialogs.url"},
		{"bad sessions prune_after", base + "sessions:\n  prune_after: soon\n", "sessions.prune_after"},
		{"zero sessions prune_after", base + "sessions:\n  prune_after: 0s\n", "sessions.prune_after"},
		{"bad journal lag_max", base + "journal:\n  lag_max: soon\n", "journal.lag_max"},
		{"bad inbox retention", base + "ingest:\n  retention: 2w\n", "ingest.retention"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

func TestParseJournal(t *testing.T) {
	c := MustParseConfig(t, "projects:\n  js: {}\njournal:\n  victorialogs:\n    url: http://127.0.0.1:9428\n    headers: {Authorization: \"Bearer ${VL_TOKEN}\"}\n")
	require.NotNil(t, c.Journal.VictoriaLogs)
	assert.Equal(t, "Bearer t", c.Journal.VictoriaLogs.HeaderValues(func(string) string { return "t" })["Authorization"])
	assert.Equal(t, DefaultJournalLagMax, c.Journal.LagMax.Or(DefaultJournalLagMax))
}

// TestParseSessionsPrune (#1324): empty is off; Nd and durations parse.
func TestParseSessionsPrune(t *testing.T) {
	c := MustParseConfig(t, "projects:\n  js: {}\n")
	assert.Zero(t, c.Sessions.PruneAfter.Or(0))
	c = MustParseConfig(t, "projects:\n  js: {}\nsessions:\n  prune_after: 30d\n")
	assert.Equal(t, 30*24*time.Hour, c.Sessions.PruneAfter.Or(0))
	// Without a range check this wraps to a short positive retention period.
	_, err := Parse([]byte("projects: {js: {}}\nsessions: {prune_after: 213504d}\n"))
	require.ErrorContains(t, err, "sessions.prune_after")
}

// TestSessionOptions (#304): the pool overrides the agent per option id,
// and model and effort are shorthand for their ACP ids.
func TestSessionOptions(t *testing.T) {
	c := MustParseConfig(t, hostBase+"    model: claude-oauth:opus\n    effort: low\n    config_options: {mode: fast}\npools:\n  p:\n    agent: a\n    dir: /w\n    model: openai-oauth:gpt\n  q:\n    agent: a\n    dir: /w\n    config_options: {reasoning_effort: high}\n")
	assert.Equal(t, map[string]string{"model": "openai-oauth:gpt", "reasoning_effort": "low", "mode": "fast"}, c.SessionOptions("p", "a"))
	assert.Equal(t, map[string]string{"model": "claude-oauth:opus", "reasoning_effort": "high", "mode": "fast"}, c.SessionOptions("q", "a"))
	assert.Equal(t, map[string]string{"model": "claude-oauth:opus", "reasoning_effort": "low", "mode": "fast"}, c.SessionOptions("", "a"), "manual session")
}

func TestParsePoolAdmin(t *testing.T) {
	c := MustParseConfig(t, poolBase+"    admin: [config-reload, session-list]\n")
	assert.True(t, c.Pools["p"].Allows("session-list"))
	assert.False(t, c.Pools["p"].Allows("drain"))
}

// TestParseMaxTickets (JOB-189): max_tickets is a count for ticket pools.
func TestParseMaxTickets(t *testing.T) {
	c := MustParseConfig(t, poolBase+"    max_tickets: 1\n")
	assert.Equal(t, 1, c.Pools["p"].MaxTickets)
	c = MustParseConfig(t, poolBase)
	assert.Zero(t, c.Pools["p"].MaxTickets, "unlimited by default")

	_, err := Parse([]byte(poolBase + "    max_tickets: -1\n"))
	require.ErrorContains(t, err, "max_tickets must be >= 0")
	_, err = Parse([]byte(poolBase + "    type: chat\n    max_tickets: 1\n"))
	require.ErrorContains(t, err, "max_tickets does not apply to chat pools")
}

// TestParseInterrupt (JOB-206): interrupt is allow, queue or refuse, and
// an unset field cancels turns as before.
func TestParseInterrupt(t *testing.T) {
	c := MustParseConfig(t, poolBase)
	assert.True(t, c.Pools["p"].CancelsTurn(), "allow by default")
	assert.False(t, c.Pools["p"].RefusesInterrupt())
	for mode, want := range map[string][2]bool{"allow": {true, false}, "queue": {false, false}, "refuse": {false, true}} {
		c, err := Parse([]byte(poolBase + "    interrupt: " + mode + "\n"))
		require.NoError(t, err, mode)
		assert.Equal(t, want[0], c.Pools["p"].CancelsTurn(), mode)
		assert.Equal(t, want[1], c.Pools["p"].RefusesInterrupt(), mode)
	}
	_, err := Parse([]byte(poolBase + "    interrupt: never\n"))
	require.ErrorContains(t, err, `interrupt "never" must be "allow", "queue" or "refuse"`)
}

func TestParseTriggers(t *testing.T) {
	base := hostBase + "pools:\n  dev:\n    agent: a\n    dir: /w\n"
	c := MustParseConfig(t, base+`triggers:
  replan:
    when: {pool: dev, ready_below: 1}
    ticket: {pool: dev, title: Plan, priority: 1, labels: [plan]}
    cooldown: 10m
    cooldown_max: 2h
  nightly:
    when: {cron: "0 6 * * *", timezone: Europe/Berlin}
    ticket: {title: Review}
`)
	r := c.Triggers["replan"]
	require.NotNil(t, r.When.ReadyBelow)
	assert.Equal(t, 1, *r.When.ReadyBelow)
	assert.Equal(t, Dur("2h"), r.CooldownMax)
	assert.Equal(t, "js", r.Ticket.Project, "project from the ticket's pool")
	assert.Equal(t, "js", c.Triggers["nightly"].Ticket.Project, "project defaults to default_project")

	trig := func(s string) string { return base + "triggers:\n  t:\n" + s }
	tests := []struct{ name, yaml, want string }{
		{"empty when", trig("    when: {}\n    ticket: {title: x}\n"), "a check, learnings or edits"},
		{"learnings min", trig("    when: {learnings: {min: 0}}\n    ticket: {title: x}\n"), "learnings.min must be >= 1"},
		{"learnings every", trig("    when: {learnings: {min: 1, every: soon}}\n    ticket: {title: x}\n"), "learnings.every"},
		{"timeout without check", trig("    when: {ready_below: 1, check_timeout: 1s}\n    ticket: {title: x}\n"), "check_timeout needs check"},
		{"bad check timeout", trig("    when: {check: 'true', check_timeout: 0s}\n    ticket: {title: x}\n"), "positive duration"},
		{"unknown pool", trig("    when: {pool: nope, ready_below: 1}\n    ticket: {title: x}\n"), `unknown pool "nope"`},
		{"unknown ticket pool", trig("    when: {ready_below: 1}\n    ticket: {pool: nope, title: x}\n"), `ticket: unknown pool "nope"`},
		{"bad cron", trig("    when: {cron: \"61 * * * *\"}\n    ticket: {title: x}\n"), "when: cron"},
		{"negative cooldown", trig("    when: {ready_below: 1}\n    ticket: {title: x}\n    cooldown: -1m\n"), "cooldown"},
		{"cooldown_max without cooldown", trig("    when: {ready_below: 1}\n    ticket: {title: x}\n    cooldown_max: 1h\n"), "cooldown_max needs a cooldown"},
		{"cooldown_max below cooldown", trig("    when: {ready_below: 1}\n    ticket: {title: x}\n    cooldown: 10m\n    cooldown_max: 5m\n"), "at least as long"},
		{"bad cooldown_max", trig("    when: {ready_below: 1}\n    ticket: {title: x}\n    cooldown: 10m\n    cooldown_max: soon\n"), "cooldown_max"},
		{"negative threshold", trig("    when: {open_above: -1}\n    ticket: {title: x}\n"), ">= 0"},
		{"no title", trig("    when: {ready_below: 1}\n    ticket: {pool: dev}\n"), "title is required"},
		{"bad timezone", trig("    when: {cron: \"0 6 * * *\", timezone: Mars/Base}\n    ticket: {title: x}\n"), "timezone"},
		{"unknown key", trig("    when: {ready_below: 1, nope: 1}\n    ticket: {title: x}\n"), "nope"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.yaml))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

func TestParseTelemetry(t *testing.T) {
	c := MustParseConfig(t, "telemetry:\n  metrics_listen: 127.0.0.1:9464\n  otlp_endpoint: http://127.0.0.1:4318\n")
	assert.Equal(t, "127.0.0.1:9464", c.Telemetry.MetricsListen)
	assert.Equal(t, "http://127.0.0.1:4318", c.Telemetry.OTLPEndpoint)

	c = MustParseConfig(t, "projects:\n  js: {}\n")
	assert.Empty(t, c.Telemetry.MetricsListen, "off by default")
	assert.Empty(t, c.Telemetry.TracesURL())
	assert.Empty(t, c.Telemetry.LogsURL())
	assert.Nil(t, c.Telemetry.Headers(func(string) string { return "" }))
}

func TestTelemetrySignals(t *testing.T) {
	c := MustParseConfig(t, `
telemetry:
  otlp_endpoint: http://127.0.0.1:4318/
  otlp_logs_endpoint: http://vl:9428/insert/opentelemetry/v1/logs
  otlp_headers:
    Authorization: Bearer ${TOKEN}
    X-Static: plain
`)
	tel := c.Telemetry
	assert.Equal(t, "http://127.0.0.1:4318/v1/traces", tel.TracesURL(), "base path when no override")
	assert.Equal(t, "http://vl:9428/insert/opentelemetry/v1/logs", tel.LogsURL())
	assert.Equal(t, "Bearer ${TOKEN}", tel.OTLPHeaders["Authorization"], "stored unexpanded")
	env := map[string]string{"TOKEN": "s3cret"}
	assert.Equal(t, map[string]string{"Authorization": "Bearer s3cret", "X-Static": "plain"},
		tel.Headers(func(k string) string { return env[k] }))

	c = MustParseConfig(t, "telemetry:\n  otlp_traces_endpoint: http://vt/x\n")
	assert.Equal(t, "http://vt/x", c.Telemetry.TracesURL(), "override alone enables traces")
	assert.Empty(t, c.Telemetry.LogsURL())

	c = MustParseConfig(t, "telemetry:\n  instance: selfdev\n  resource:\n    deployment.environment: ${ENV}\n")
	assert.Equal(t, "selfdev", c.Telemetry.Instance)
	assert.Equal(t, "${ENV}", c.Telemetry.Resource["deployment.environment"], "stored unexpanded")
	assert.Equal(t, map[string]string{"deployment.environment": "prod"},
		c.Telemetry.ResourceAttrs(func(string) string { return "prod" }))
}

func TestDuration(t *testing.T) {
	def := 5 * time.Minute
	tests := []struct {
		in   string
		want time.Duration
	}{
		{"90s", 90 * time.Second},
		{"", def},
		{"garbage", def},
		{"-1m", def},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, Duration(tt.in, def), "%q", tt.in)
	}
}

// TestParseGatewayChatRemoved: Matrix and Discord gateways were removed,
// so a config that still names one fails to load with the reason.
func TestParseGatewayChatRemoved(t *testing.T) {
	_, err := Parse([]byte(poolsYAML + `  chat:
    agent: claude
    type: chat
    dir: /work
gateway:
  ops:
    network: matrix
    token_file: matrix-token
    pool: chat
`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Matrix and Discord were removed")
}

// TestParseA2AGateway (#547): an a2a gateway needs a url, token and chat
// pool, names only known escalation causes, and takes no rooms.
func TestParseA2AGateway(t *testing.T) {
	base := poolsYAML + `  chat:
    agent: claude
    type: chat
    dir: /work
gateway:
  hermes:
    network: a2a
    url: https://hermes.example/a2a
    token_file: hermes-token
    pool: chat
    escalations: [run, pool]
    poll: 10s
`
	c := MustParseConfig(t, base)
	g := c.Gateway["hermes"]
	assert.Equal(t, []string{"run", "pool"}, g.Escalations)
	assert.Equal(t, 10*time.Second, g.PollDuration())
	assert.Equal(t, 30*time.Second, Gateway{}.PollDuration())

	for name, bad := range map[string][2]string{
		"no url":        {"url: https://hermes.example/a2a", `url: ""`},
		"url with user": {"url: https://hermes.example/a2a", "url: https://u:p@hermes.example/a2a"},
		"no token":      {"token_file: hermes-token", `token_file: ""`},
		"ticket pool":   {"pool: chat", "pool: main"},
		"unknown cause": {"escalations: [run, pool]", "escalations: [run, nope]"},
		"short poll":    {"poll: 10s", "poll: 10ms"},
		"rooms":         {"poll: 10s", "poll: 10s\n    rooms: [\"!r:x\"]"},
	} {
		_, err := Parse([]byte(strings.Replace(base, bad[0], bad[1], 1)))
		assert.Error(t, err, name)
	}
}

func TestIngestRetention(t *testing.T) {
	assert.Equal(t, DefaultInboxRetention, Ingest{}.Retention.Or(DefaultInboxRetention))
	assert.Equal(t, 3*24*time.Hour, Ingest{Retention: "3d"}.Retention.Or(DefaultInboxRetention))
	assert.Equal(t, 36*time.Hour, Ingest{Retention: "36h"}.Retention.Or(DefaultInboxRetention))
}

const ingestApp = "identities:\n  lapp: {kind: linear-app, client_id_file: /i, client_secret_file: /s, webhook_secret_file: /w, workspace: w, teams: [ENG]}\n"

// TestIngestEndpoints (#339): endpoints parse with default paths, and a
// linear-app identity with a webhook secret and no endpoint gets an
// implicit one at /linear/webhook.
func TestIngestEndpoints(t *testing.T) {
	c := MustParseConfig(t, ingestApp+`ingest:
  spool: data/spool.db
  endpoints:
    - {name: gh-app, source: github, secret_file: secrets/gh, repos: [acme/app]}
    - {name: gh-org, source: github, secret_file: /abs/gh, path: /hooks/org}
`)
	eps := c.IngestEndpoints()
	require.Len(t, eps, 3)
	assert.Equal(t, "/github/gh-app", eps[0].EndpointPath())
	assert.Equal(t, "/hooks/org", eps[1].EndpointPath())
	assert.Equal(t, IngestEndpoint{Name: "linear-lapp", Source: IngestLinear, Identity: "lapp", Path: LinearWebhookPath, Implicit: true}, eps[2])
	assert.Equal(t, "/r/data/spool.db", c.Ingest.SpoolPath(Root{Dir: "/r"}))
	assert.Equal(t, "/r/ingest/spool.db", Ingest{}.SpoolPath(Root{Dir: "/r"}))

	// Naming the identity in an endpoint replaces the implicit one.
	c = MustParseConfig(t, ingestApp+"ingest:\n  endpoints:\n    - {name: lin, source: linear, identity: lapp}\n")
	eps = c.IngestEndpoints()
	require.Len(t, eps, 1)
	assert.Equal(t, "/linear/lin", eps[0].EndpointPath())

	// Identity only, no ingest block: /linear/webhook still served.
	c = MustParseConfig(t, ingestApp)
	require.Len(t, c.IngestEndpoints(), 1)
	assert.Equal(t, LinearWebhookPath, c.IngestEndpoints()[0].EndpointPath())
}

// TestIngestPollers (#341): defaults, and every validation error.
func TestIngestPollers(t *testing.T) {
	const pat = "identities:\n  me: {kind: github-token, token_file: /pat, repos: [\"me/*\"]}\n  lin: {kind: linear, token_file: /l, workspace: w, teams: [ENG]}\n"
	c := MustParseConfig(t, pat+"ingest:\n  pollers:\n    - {name: p, source: github, repos: [me/app], identity: me}\n    - {name: q, source: github, repos: [x/y], events: [issues], interval: 30s}\n")
	ps := c.Ingest.Pollers
	require.Len(t, ps, 2)
	assert.Equal(t, time.Minute, ps[0].Interval.Or(DefaultPollInterval))
	assert.Equal(t, PollerEvents, ps[0].EventSet())
	assert.Equal(t, 30*time.Second, ps[1].Interval.Or(DefaultPollInterval))
	assert.Equal(t, []string{"issues"}, ps[1].EventSet())

	for name, tc := range map[string]struct{ yaml, want string }{
		"bad name":       {"ingest:\n  pollers: [{name: A_b, source: github, repos: [a/b]}]\n", "[a-z0-9-]+"},
		"dup name":       {"ingest:\n  pollers: [{name: a, source: github, repos: [a/b]}, {name: a, source: github, repos: [a/b]}]\n", "already used"},
		"endpoint name":  {"ingest:\n  endpoints: [{name: a, source: github, secret_file: s}]\n  pollers: [{name: a, source: github, repos: [a/b]}]\n", "already used"},
		"source":         {"ingest:\n  pollers: [{name: a, source: linear, repos: [a/b]}]\n", "source must be github"},
		"no repos":       {"ingest:\n  pollers: [{name: a, source: github}]\n", "needs repos"},
		"bad repo":       {"ingest:\n  pollers: [{name: a, source: github, repos: [nope]}]\n", "owner/name"},
		"bad event":      {"ingest:\n  pollers: [{name: a, source: github, repos: [a/b], events: [push]}]\n", "must be one of"},
		"short interval": {"ingest:\n  pollers: [{name: a, source: github, repos: [a/b], interval: 1s}]\n", "at least 10s"},
		"linear id":      {pat + "ingest:\n  pollers: [{name: a, source: github, repos: [a/b], identity: lin}]\n", "github-app or github-token"},
		"not covered":    {pat + "ingest:\n  pollers: [{name: a, source: github, repos: [a/b], identity: me}]\n", "does not cover a/b"},
	} {
		_, err := Parse([]byte(tc.yaml))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), tc.want, name)
	}
}

func TestIngestEndpointErrors(t *testing.T) {
	for name, tc := range map[string]struct{ yaml, want string }{
		"bad name":           {"ingest:\n  endpoints: [{name: Bad_Name, source: github, secret_file: s}]\n", "[a-z0-9-]+"},
		"duplicate name":     {"ingest:\n  endpoints: [{name: a, source: github, secret_file: s}, {name: a, source: github, secret_file: t, path: /x}]\n", "duplicate name"},
		"duplicate path":     {"ingest:\n  endpoints: [{name: a, source: github, secret_file: s, path: /x}, {name: b, source: github, secret_file: t, path: /x}]\n", "already used"},
		"bad source":         {"ingest:\n  endpoints: [{name: a, source: jira, secret_file: s}]\n", "azdo or generic"},
		"generic no header":  {"ingest:\n  endpoints: [{name: a, source: generic, secret_file: s}]\n", "needs signature_header"},
		"header on github":   {"ingest:\n  endpoints: [{name: a, source: github, secret_file: s, signature_header: X}]\n", "for generic endpoints"},
		"no secret":          {"ingest:\n  endpoints: [{name: a, source: github}]\n", "exactly one"},
		"both secrets":       {ingestApp + "ingest:\n  endpoints: [{name: a, source: linear, secret_file: s, identity: lapp}]\n", "exactly one"},
		"unknown identity":   {"ingest:\n  endpoints: [{name: a, source: linear, identity: nope}]\n", "Linear or Azure DevOps identity"},
		"repos on linear":    {"ingest:\n  endpoints: [{name: a, source: linear, secret_file: s, repos: [a/b]}]\n", "repos is for github"},
		"bad repo":           {"ingest:\n  endpoints: [{name: a, source: github, secret_file: s, repos: [nope]}]\n", "owner/name"},
		"relative path":      {"ingest:\n  endpoints: [{name: a, source: github, secret_file: s, path: x}]\n", "must start with /"},
		"shadows identities": {ingestApp + "ingest:\n  endpoints: [{name: a, source: linear, secret_file: s, path: /linear/webhook}]\n", "name the identity"},
	} {
		_, err := Parse([]byte(tc.yaml))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), tc.want, name)
	}
}

// TestLinearAskOnIssue: unset means off; true opts in (JOB-114).
func TestLinearAskOnIssue(t *testing.T) {
	c, err := Parse(nil)
	require.NoError(t, err)
	assert.False(t, c.Linear.AsksOnIssue())
	c = MustParseConfig(t, "linear:\n  ask_on_issue: true\n")
	assert.True(t, c.Linear.AsksOnIssue())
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
		_, err := Parse([]byte(base + tc.yaml))
		if tc.err == "" {
			assert.NoError(t, err, name)
		} else if assert.Error(t, err, name) {
			assert.Contains(t, err.Error(), tc.err, name)
		}
	}
}

const disabledPack = `
#Pack: {
    path: "."
    prefix: ""
    vars: {pool_on: *true | bool, wf_on: *true | bool, tr_on: *true | bool}
    let V = vars
    pools: dev: {enabled: V.pool_on, agent: "a", dir: "/w"}
    workflows: flow: {enabled: V.wf_on, steps: [{id: "one", pool: "dev", title: "t", prompt: "p"}]}
    triggers: kick: {enabled: V.tr_on, when: cron: "0 * * * *", run: {workflow: "flow", key: "k"}}
}
`

func loadDisabled(t *testing.T, vars, extra string) (*Config, error) {
	t.Helper()
	return loadPack(t, t.TempDir(), disabledPack+"\npacks: p: #Pack & {vars: "+vars+"}\n", extra)
}

func TestPackEnabled(t *testing.T) {
	c, err := loadDisabled(t, "{}", "")
	require.NoError(t, err)
	assert.Contains(t, c.Pools, "dev")
	assert.Contains(t, c.Workflows, "flow")
	assert.Contains(t, c.Triggers, "kick")
	assert.Empty(t, c.Disabled)

	c, err = loadDisabled(t, "{pool_on: false, wf_on: false, tr_on: false}", "")
	require.NoError(t, err)
	assert.Empty(t, c.Pools)
	assert.Empty(t, c.Workflows)
	assert.Empty(t, c.Triggers)
	assert.Equal(t, Disabled{Pools: []string{"dev"}, Workflows: []string{"flow"}, Triggers: []string{"kick"}}, c.Disabled)

	_, err = loadDisabled(t, "{tr_on: false}", "workflows:\n  flow:\n    enabled: false\n")
	require.NoError(t, err)
}

func TestPackDisabledRefs(t *testing.T) {
	_, err := loadDisabled(t, "{wf_on: false}", "")
	require.ErrorContains(t, err, "trigger kick: run: workflow flow is disabled")
	_, err = loadDisabled(t, "{pool_on: false, tr_on: false}", "")
	require.ErrorContains(t, err, "workflow flow: step one: pool dev is disabled")
	_, err = loadDisabled(t, "{pool_on: false, wf_on: false, tr_on: false}", "hooks:\n  - {on: claim, command: x, pools: [dev]}\n")
	require.ErrorContains(t, err, "hooks[0]: pool dev is disabled")
}

func TestPackDisabledValidated(t *testing.T) {
	_, err := loadDisabled(t, "{pool_on: false, wf_on: false, tr_on: false}", "pools:\n  dev:\n    agent: nosuch\n")
	require.ErrorContains(t, err, "nosuch")
}

// TestPoolLabels (JOB-81): a pool's labels load, a host adds to a pack
// pool's instead of replacing them, and a packs entry gives its pools
// instance:<name> and pack:<pack> from its prefix.
func TestPoolLabels(t *testing.T) {
	c := loadFixture(t, ghInstance+"\n"+gizmoInstance,
		"pools:\n  gz-dev: {labels: [review, sonnet]}\n  own: {agent: a, dir: /tmp, labels: [solo]}\n")
	assert.Equal(t, []string{"instance:gh", "pack:gh"}, c.Pools["dev"].Labels, "no prefix: instance is the pack")
	assert.Equal(t, []string{"instance:gz", "pack:gh", "review", "sonnet"}, c.Pools["gz-dev"].Labels, "host adds to the pack's")
	assert.Equal(t, []string{"instance:gz", "pack:gh"}, c.Pools["gz-plan"].Labels)
	assert.Equal(t, []string{"solo"}, c.Pools["own"].Labels, "a host pool is in no instance")
}

// TestPoolLabelsInvalid: labels must be strings with no whitespace or
// comma, and are not silently coerced.
func TestPoolLabelsInvalid(t *testing.T) {
	for name, tc := range map[string]struct{ yaml, want string }{
		"not a string": {"[1]", "labels"},
		"a map":        {"[{a: b}]", "labels"},
		"empty":        {`[""]`, "must not be empty"},
		"space":        {`["a b"]`, "whitespace"},
		"comma":        {`["a,b"]`, "comma"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := loadService(t, t.TempDir(), hostBase+"pools:\n  p: {agent: a, dir: /tmp, labels: "+tc.yaml+"}\n")
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// TestPoolHasLabels (JOB-81): every wanted label must be on the pool, and
// k=v matches the label k:v.
func TestPoolHasLabels(t *testing.T) {
	t.Parallel()
	p := Pool{Labels: []string{"instance:sap", "pack:github", "review"}}
	for _, tc := range []struct {
		want []string
		ok   bool
	}{
		{[]string{"review"}, true},
		{[]string{"instance=sap"}, true},
		{[]string{"instance:sap"}, true},
		{[]string{"instance=sap", "review"}, true},
		{[]string{"instance=other"}, false},
		{[]string{"review", "sonnet"}, false},
		{[]string{"inst"}, false},
	} {
		assert.Equal(t, tc.ok, p.HasLabels(tc.want), "%v", tc.want)
	}
	assert.False(t, Pool{}.HasLabels([]string{"review"}))
}

// TestIDSpec: the global ids block, a per-project override, and bad
// specs rejected at load (JOB-57).
func TestIDSpec(t *testing.T) {
	c := MustParseConfig(t, `default_project: js
ids: {generator: ulid}
projects:
  js: {}
  hq: {ids: {generator: words, words: 2, separator: _}}
`)
	assert.Equal(t, ids.Spec{Generator: ids.ULID}, c.IDSpec("js"))
	assert.Equal(t, ids.Spec{Generator: ids.Words, Words: 2, Separator: "_"}, c.IDSpec("hq"))
	assert.Equal(t, ids.Spec{Generator: ids.ULID}, c.IDSpec("other"))

	c = MustParseConfig(t, "projects:\n  js: {}\n")
	assert.Equal(t, ids.Spec{Generator: ids.Sonyflake}, c.IDSpec("js"), "default")

	_, err := Parse([]byte("ids: {generator: nope}\n"))
	require.ErrorContains(t, err, "unknown generator")
	_, err = Parse([]byte("projects:\n  js: {ids: {generator: seq, words: 3}}\n"))
	require.ErrorContains(t, err, "project js")
}

func TestStoreConfig(t *testing.T) {
	c, err := Parse(nil)
	require.NoError(t, err)
	assert.Equal(t, StoreSQLite, c.Store.DriverName())

	c = MustParseConfig(t, "store:\n  driver: postgres\n  dsn_file: pg.dsn\n")
	assert.Equal(t, StorePostgres, c.Store.DriverName())
	dir := t.TempDir()
	testutil.WriteText(t, filepath.Join(dir, "pg.dsn"), "postgres://u@h/db\n")
	dsn, err := c.Store.DSN(t.Context(), dir)
	require.NoError(t, err)
	assert.Equal(t, "postgres://u@h/db", dsn)

	for _, bad := range []string{
		"store:\n  driver: postgres\n",
		"store:\n  driver: mysql\n",
		"store:\n  dsn_file: pg.dsn\n",
	} {
		_, err := Parse([]byte(bad))
		assert.Error(t, err, bad)
	}
}

func TestFindRoot(t *testing.T) {
	dir := t.TempDir()
	testutil.WriteFile(t, filepath.Join(dir, FileName), nil, 0o600)
	deep := filepath.Join(dir, "a", "b")
	require.NoError(t, os.MkdirAll(deep, 0o700))

	r, err := FindRoot("", deep)
	require.NoError(t, err)
	assert.Equal(t, dir, r.Dir)
	assert.Equal(t, filepath.Join(dir, "sessions", "x"), r.SessionDir("x"))

	r, err = FindRoot(dir, "/")
	require.NoError(t, err)
	assert.Equal(t, dir, r.Dir)

	_, err = FindRoot(deep, "/")
	assert.Error(t, err, "explicit root without jobshop.yaml is rejected")
	// Agents run tests inside a Jobshop root, so the temp dir may have a
	// jobshop.yaml above it; only expect ErrNoRoot when it does not.
	empty := t.TempDir()
	if above, err := FindRoot("", empty); err == nil {
		assert.NotEqual(t, empty, above.Dir)
	} else {
		assert.ErrorIs(t, err, ErrNoRoot)
	}
}

// SESSION_DIR is expanded by the controller, not the CUE evaluator.
func TestSessionDirArg(t *testing.T) {
	c := mustLoadPack(t, t.TempDir(), `
agents: j: {command: "jcode", args: ["acp", "--socket", "${SESSION_DIR}/jcode.sock"]}
pools: dev: {agent: "j", repo: "/w", prompt: "x"}
`, "")
	assert.Equal(t, []string{"acp", "--socket", "${SESSION_DIR}/jcode.sock"}, c.Agents["j"].Args)
}

const trigPool = "pools:\n  dev:\n    agent: a\n    project: js\n    dir: /tmp\n"

// TestTriggerBodyFile: a pack trigger's body_file is read relative to the
// pack and var-substituted; a host one is relative to jobshop.yaml and
// literal; config sources name the file (#382).
func TestTriggerBodyFile(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{"p/bodies/t1.md": "repo {{.repo}}\n", "host.md": "host ${repo}\n"})
	c := mustLoadPack(t, dir, `packs: x: {
 path: "p"
 vars: repo: "o/r"
 pools: dev: {agent: "a", project: "js", dir: "/tmp"}
 triggers: t1: {when: {pool: "dev", ready_below: 1}, ticket: {pool: "dev", title: "hi", body_file: "bodies/t1.md"}}
}`, "triggers:\n  t2:\n    when: {pool: x-dev, ready_below: 1}\n    ticket:\n      pool: x-dev\n      title: hi\n      body_file: host.md\n")
	assert.Equal(t, "repo o/r\n", c.Triggers["x-t1"].Ticket.Body)
	assert.Equal(t, "host ${repo}\n", c.Triggers["t2"].Ticket.Body)
	assert.Equal(t, []string{filepath.Join(dir, "p", "bodies", "t1.md")}, c.Sources["triggers.x-t1.ticket.body"])
	assert.Equal(t, []string{filepath.Join(dir, "host.md")}, c.Sources["triggers.t2.ticket.body"])
}

func TestTriggerBodyFileBoth(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{
		"b.md": "x",
		FileName: hostBase + trigPool +
			"triggers:\n  t:\n    when: {pool: dev, ready_below: 1}\n    ticket:\n      pool: dev\n      title: hi\n      body: inline\n      body_file: b.md\n",
	})
	_, err := LoadFile(filepath.Join(dir, FileName))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "set body or body_file, not both")
}
