package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func TestConfigHookValidation(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{
		FileName: `pack: pack.cue
automation:
  http: true
  shell: true
  credentials:
    private:
      origins: [https://example.com]
      header: Authorization
      secret: missing-token
jev:
  enabled: true
  endpoint: https://example.com/decide
  api_key: missing-key
`,
		pack.CUEFileName: `package example
projects: js: {}
workflows: example: {
    on_start: "hooks.star:begin"
    on_step_completed: "hooks.star:completed"
}
`,
		"helper.star": "message = \"ready\"\n",
	})
	valid := `load("helper.star", "message")
def begin(run):
    return []
def completed(run, step):
    return []
`
	hooks := filepath.Join(dir, "hooks.star")
	testutil.WriteText(t, hooks, valid)
	cfg, err := LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err, "offline checking must not read missing credential files")
	require.Contains(t, cfg.Watch.Files, filepath.Join(dir, "helper.star"), "imported helpers must participate in reloads")
	sentinel := filepath.Join(dir, "should-not-exist")
	for _, tc := range []struct{ body, want string }{
		{"def begin(:\n", "hooks.star"},
		{"def other(run):\n    return []\n", "exported function not found"},
		{"def begin(run, extra):\n    return []\ndef completed(run, step):\n    return []\n", "begin"},
		{"def begin(run):\n    return []\ndef completed(run):\n    return []\n", "completed"},
		{fmt.Sprintf("shell([\"/bin/touch\", %q])\n", sentinel) + valid, "unavailable during module loading"},
	} {
		testutil.WriteText(t, hooks, tc.body)
		_, err := LoadFile(filepath.Join(dir, FileName))
		require.ErrorIs(t, err, pack.ErrPack)
		require.ErrorContains(t, err, tc.want)
	}
	_, err = os.Stat(sentinel)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestAutomationConfig(t *testing.T) {
	_, err := Parse([]byte(`automation:
  http: true
  shell: true
  timeout: 30s
  credentials:
    github:
      origins: [https://api.github.com]
      header: Authorization
      prefix: 'Bearer '
      secret: /run/secrets/github
jev:
  enabled: true
  endpoint: https://jev.example.com/v1/chat/completions
  api_key: /run/secrets/jev
`))
	require.NoError(t, err, "validation must not read secret files or invoke external capabilities")

	for _, tc := range []struct {
		name, input, message string
	}{
		{"timeout", "automation: {timeout: eventually}", "automation.timeout"},
		{"negative output", "automation: {output_bytes: -1}", "automation.output_bytes"},
		{"missing Jev endpoint", "jev: {enabled: true, api_key: /not/read}", "jev.endpoint"},
		{"missing Jev key", "jev: {enabled: true, endpoint: https://jev.example.com}", "jev.api_key"},
		{"credential URL userinfo", "automation: {credentials: {github: {origins: ['https://user:password@api.github.com'], header: Authorization, secret: /not/read}}}", "origins"},
		{"credential URL path", "automation: {credentials: {github: {origins: ['https://api.github.com/repos'], header: Authorization, secret: /not/read}}}", "origins"},
		{"invalid header", "automation: {credentials: {github: {origins: ['https://api.github.com'], header: 'bad header', secret: /not/read}}}", "header"},
		{"missing secret", "automation: {credentials: {github: {origins: ['https://api.github.com'], header: Authorization}}}", "secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.input))
			require.ErrorContains(t, err, tc.message)
		})
	}
}

func TestAutomationCapabilitiesAreHostOnly(t *testing.T) {
	for _, key := range []string{"automation", "jev"} {
		t.Run(key, func(t *testing.T) {
			_, err := loadPack(t, t.TempDir(), key+": {enabled: true}", "")
			require.ErrorContains(t, err, key)
		})
	}
}

func TestAdmissionConfig(t *testing.T) {
	base := "projects:\n  js: {}\nagents:\n  a:\n    command: x\ningest:\n  admission:\n"
	c := MustParseConfig(t, base+`    - name: redact
      type: mutating
      command: ./redact
      match: {sources: [github], repos: ["acme/*"], bots: false}
    - name: remote
      type: validating
      url: https://hooks.example/check
      secret_file: secrets/hook
      timeout: 5s
      retry: {attempts: 3, backoff: 500ms, max_backoff: 10s}
      failure_policy: ignore
      match: {projects: [js], teams: [ENG]}
`)
	require.Len(t, c.Ingest.Admission, 2)
	assert.Equal(t, FailurePolicyFail, c.Ingest.Admission[0].Policy())
	assert.Equal(t, FailurePolicyIgnore, c.Ingest.Admission[1].Policy())
	assert.Equal(t, HTTPRetry{Attempts: 3, Backoff: "500ms", MaxBackoff: "10s"}, c.Ingest.Admission[1].Retry)

	for _, tt := range []struct{ name, hook, want string }{
		{"bad name", "    - {name: Bad, type: mutating, command: x}\n", "name must match"},
		{"bad type", "    - {name: a, type: sometimes, command: x}\n", "type"},
		{"no transport", "    - {name: a, type: mutating}\n", "exactly one of command and url"},
		{"both transports", "    - {name: a, type: mutating, command: x, url: http://h}\n", "exactly one"},
		{"url no secret", "    - {name: a, type: mutating, url: http://h}\n", "secret_file is required"},
		{"bad url", "    - {name: a, type: mutating, url: ftp://h, secret_file: s}\n", "http or https"},
		{"secret on command", "    - {name: a, type: mutating, command: x, secret_file: s}\n", "secret_file is for url"},
		{"bad timeout", "    - {name: a, type: mutating, command: x, timeout: soon}\n", "timeout"},
		{"retry on command", "    - {name: a, type: mutating, command: x, retry: {attempts: 3}}\n", "retry is for url"},
		{"bad retry", "    - {name: a, type: mutating, url: http://h, secret_file: s, retry: {attempts: 50}}\n", "retry.attempts"},
		{"bad backoff", "    - {name: a, type: mutating, url: http://h, secret_file: s, retry: {backoff: soon}}\n", "retry.backoff"},
		{"bad policy", "    - {name: a, type: mutating, command: x, failure_policy: maybe}\n", "failure_policy"},
		{"bad source", "    - {name: a, type: mutating, command: x, match: {sources: [jira]}}\n", "match.sources"},
		{"bad glob", "    - {name: a, type: mutating, command: x, match: {repos: [\"[\"]}}\n", "glob"},
		{"bad project", "    - {name: a, type: mutating, command: x, match: {projects: [zz]}}\n", "unknown project"},
		{"duplicate", "    - {name: a, type: mutating, command: x}\n    - {name: a, type: mutating, command: x}\n", "duplicate"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(base + tt.hook))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "ingest.admission")
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

// Backoff doubles to max_backoff; Budget, which sizes the admission
// lease, counts every try and the longest wait between them.
func TestHTTPRetry(t *testing.T) {
	r := HTTPRetry{Attempts: 4, Backoff: "1s", MaxBackoff: "3s"}
	assert.Equal(t, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}, []time.Duration{r.Wait(2), r.Wait(3), r.Wait(4)})
	assert.Equal(t, 4*10*time.Second+3*3*time.Second, r.Budget(10*time.Second))
	assert.Equal(t, 30*time.Second, HTTPRetry{}.Budget(30*time.Second))
}

func TestHookURLConfig(t *testing.T) {
	base := "projects:\n  js: {}\nhooks:\n"
	c := MustParseConfig(t, base+"  - {on: action, url: https://h/guard, secret_file: s, retry: {attempts: 2}}\n")
	assert.Equal(t, "https://h/guard", c.Hooks[0].URL)
	for _, tt := range []struct{ hook, want string }{
		{"  - {on: action}\n", "exactly one of command and url"},
		{"  - {on: action, url: https://h}\n", "secret_file is required"},
		{"  - {on: action, command: x, retry: {attempts: 2}}\n", "retry is for url"},
	} {
		_, err := Parse([]byte(base + tt.hook))
		require.Error(t, err)
		assert.Contains(t, err.Error(), tt.want)
	}
}

const intakePack = `
#Pack: {
    path: "."
    prefix: *"" | string
    vars: {linear_team: string, linear_skip_labels: *"Blocked,target,proposed" | string, start: *"" | string}
    let V = vars
    workflows: {
        check: {vars: ["signal", "subject", "detail"], steps: [{id: "d", pool: "plan", title: "x", prompt: "x"}]}
        work: {
            vars: ["issue"]
            issue: "issue"
            tracker: "linear"
            linear_workspace: "acme"
            repo: "acme/app"
            steps: [{id: "i", pool: "plan", title: "x", prompt: "x"}]
        }
    }
    pools: plan: {agent: "a", dir: "/w"}
    triggers: scan: {
        when: scan: [{signal: "linear_issue_no_run", team: V.linear_team, skip_labels: V.linear_skip_labels, start: V.start}]
        run: {workflow: "check", vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}}
    }
}
`

func TestLinearIntakeSkipsTargets(t *testing.T) {
	dir := t.TempDir()
	load := func(instance string) []string {
		t.Helper()
		c := mustLoadPack(t, dir, intakePack+instance, "")
		sigs := c.Triggers["scan"].When.Scan
		require.Len(t, sigs, 1)
		assert.Equal(t, "ENG", sigs[0].Team)
		return strings.Split(sigs[0].SkipLabels, ",")
	}
	assert.Subset(t, load(`packs: pk: #Pack & {vars: linear_team: "ENG"}`), []string{"target", "proposed", "Blocked"})
	assert.Subset(t, load(`packs: pk: #Pack & {vars: {linear_team: "ENG", linear_skip_labels: "Blocked,target,proposed,wontfix"}}`), []string{"target", "proposed", "wontfix"})
}

func TestLinearIntakeStart(t *testing.T) {
	dir := t.TempDir()
	load := func(start string) (*Config, error) {
		return loadPack(t, dir, intakePack+`packs: app: #Pack & {prefix: "app-", vars: {linear_team: "ENG", start: "`+start+`"}}`, "")
	}
	c, err := load("work")
	require.NoError(t, err)
	tr := c.Triggers["app-scan"]
	assert.Equal(t, "app-work", tr.ScanStart("linear_issue_no_run"))
	assert.Empty(t, tr.ScanStart("issue_no_run"))
	_, err = load("check")
	require.ErrorContains(t, err, "must have tracker linear")
	_, err = load("nope")
	require.ErrorContains(t, err, "unknown workflow")
}

// TestParsePoolRepos (JOB-207): repos keys a pool's sessions by GitHub
// repo, each with its own checkout.
func TestParsePoolRepos(t *testing.T) {
	base := "projects:\n  js: {}\nagents:\n  a:\n    command: x\npools:\n  p:\n    agent: a\n"
	c := MustParseConfig(t, base+"    repo: /src/a\n    ref: origin/master\n    repos:\n      o/b: {checkout: /src/b}\n      o/c: {checkout: /src/c, ref: origin/main}\n")
	p := c.Pools["p"]
	assert.Equal(t, []string{"o/b", "o/c"}, p.RepoKeys())
	assert.Equal(t, "o/b", p.RepoKey("O/B"), "GitHub names are not case sensitive")
	assert.Empty(t, p.RepoKey("o/a"))
	repo, ref := p.Checkout("o/b")
	assert.Equal(t, [2]string{"/src/b", "origin/master"}, [2]string{repo, ref}, "ref defaults to the pool's")
	repo, ref = p.Checkout("o/c")
	assert.Equal(t, [2]string{"/src/c", "origin/main"}, [2]string{repo, ref})
	repo, ref = p.Checkout("")
	assert.Equal(t, [2]string{"/src/a", "origin/master"}, [2]string{repo, ref})
	repo, _ = p.Checkout("o/gone")
	assert.Equal(t, "/src/a", repo, "a dropped key falls back to the default checkout")

	for _, tc := range []struct{ name, yaml, want string }{
		{"no default repo", "    dir: /w\n    repos:\n      o/b: {checkout: /src/b}\n", "repos needs repo"},
		{"bad key", "    repo: /src/a\n    repos:\n      b: {checkout: /src/b}\n", `key "b" must be owner/name`},
		{"no checkout", "    repo: /src/a\n    repos:\n      o/b: {}\n", "o/b: checkout is required"},
		{"case duplicate", "    repo: /src/a\n    repos:\n      o/b: {checkout: /x}\n      O/B: {checkout: /y}\n", "differ only in case"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(base + tc.yaml))
			require.ErrorContains(t, err, tc.want)
		})
	}
}
