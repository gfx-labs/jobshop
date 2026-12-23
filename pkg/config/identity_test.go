package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

func TestBuiltinMetaPacksIncludesIssue(t *testing.T) {
	t.Parallel()
	c := &config.Config{}
	assert.Contains(t, config.BuiltinMetaPacks, domain.MetaIssue)
	assert.True(t, c.KnownMetaPack(domain.MetaIssue))
}

func TestTokenIdentityConfig(t *testing.T) {
	t.Parallel()
	c := config.MustParseConfig(t, `
identities:
  jira:
    kind: token
    token_file: /etc/jira-token
    api_url: https://acme.atlassian.net/rest/api/3
    auth_scheme: Basic
    targets: ["PROJ-*", "OPS-*"]
    webhook_secret_file: /etc/jira-webhook
  gitlab:
    kind: token
    token_file: /etc/gl-token
    api_url: https://gitlab.example.com/api/v4
    auth_header: PRIVATE-TOKEN
    auth_scheme: Raw
    targets: ["*"]
  minimal:
    kind: token
    token_file: /etc/min-token
    api_url: http://127.0.0.1:8080
`)
	jira := c.Identities["jira"]
	assert.Equal(t, config.IdentityToken, jira.Kind)
	assert.Equal(t, "Basic", jira.TokenAuthScheme())
	assert.Equal(t, "Authorization", jira.TokenAuthHeader())
	assert.Equal(t, "Basic dXNlcjp0b2s=", jira.TokenAuthValue("dXNlcjp0b2s="))
	assert.Equal(t, config.SecretPath("/etc/jira-webhook"), jira.WebhookSecretFile)
	assert.True(t, jira.CoversTarget("PROJ-123"))
	assert.True(t, jira.CoversTarget("OPS-1"))
	assert.False(t, jira.CoversTarget("ENG-1"))
	assert.False(t, jira.CoversTarget(""))

	gitlab := c.Identities["gitlab"]
	assert.Equal(t, "Raw", gitlab.TokenAuthScheme())
	assert.Equal(t, "PRIVATE-TOKEN", gitlab.TokenAuthHeader())
	assert.Equal(t, "glpat-xyz", gitlab.TokenAuthValue("glpat-xyz"))
	assert.True(t, gitlab.CoversTarget("group/sub/project"))
	assert.False(t, gitlab.CoversTarget(""))

	minimal := c.Identities["minimal"]
	assert.Equal(t, "Bearer", minimal.TokenAuthScheme())
	assert.Equal(t, "Authorization", minimal.TokenAuthHeader())
	assert.Equal(t, "Bearer tok", minimal.TokenAuthValue("tok"))
	assert.False(t, minimal.CoversTarget("anything"))

	// IdentityFor checks CoversTarget alongside GitHub repos and Linear teams.
	name, ok := c.IdentityFor([]string{"jira", "minimal"}, "PROJ-42")
	assert.True(t, ok)
	assert.Equal(t, "jira", name)
	name, ok = c.IdentityFor([]string{"gitlab", "jira"}, "anything/nested")
	assert.True(t, ok)
	assert.Equal(t, "gitlab", name)
	_, ok = c.IdentityFor([]string{"jira", "minimal"}, "OTHER-1")
	assert.False(t, ok)
}

func TestTokenIdentityValidationErrors(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		yaml    string
		wantErr string
	}{
		"missing token_file": {
			yaml:    `identities: {x: {kind: token, api_url: https://api.example.com}}`,
			wantErr: "token_file is required",
		},
		"missing api_url": {
			yaml:    `identities: {x: {kind: token, token_file: /t}}`,
			wantErr: "api_url",
		},
		"non-http api_url": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: ftp://api.example.com}}`,
			wantErr: "http(s) URL with a host",
		},
		"api_url missing host": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://}}`,
			wantErr: "http(s) URL with a host",
		},
		"api_url with userinfo": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://user:pass@api.example.com}}`,
			wantErr: "must not hold credentials",
		},
		"github fields on token": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://api.example.com, repos: [a/b]}}`,
			wantErr: "GitHub kinds",
		},
		"linear fields on token": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://api.example.com, teams: [ENG]}}`,
			wantErr: "Linear kinds",
		},
		"bad target glob": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://api.example.com, targets: ["["]}}`,
			wantErr: "bad glob",
		},
		"empty target": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://api.example.com, targets: [""]}}`,
			wantErr: "empty pattern",
		},
		"invalid auth_header": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://api.example.com, auth_header: "Bad Header"}}`,
			wantErr: "valid HTTP header name",
		},
		"blank auth_scheme": {
			yaml:    `identities: {x: {kind: token, token_file: /t, api_url: https://api.example.com, auth_scheme: "   "}}`,
			wantErr: "auth_scheme",
		},
		"token fields on github-token": {
			yaml:    `identities: {x: {kind: github-token, token_file: /t, repos: [a/b], auth_scheme: Basic}}`,
			wantErr: "for kind token",
		},
		"token fields on linear": {
			yaml:    `identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [ENG], targets: ["*"]}}`,
			wantErr: "for kind token",
		},
		"unknown kind lists token": {
			yaml:    `identities: {x: {kind: unknown}}`,
			wantErr: `"token"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := config.Parse([]byte(tc.yaml))
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestAzDOConfig(t *testing.T) {
	t.Parallel()
	c := config.MustParseConfig(t, `
default_project: p
projects:
  p: {prefix: p}
agents:
  a: {command: fake}
pools:
  dev: {agent: a, dir: /tmp}
identities:
  boards:
    kind: azdo
    organization: myorg
    projects: ["Alpha", "Platform-*"]
    token_file: /etc/azdo-pat
    webhook_secret_file: /etc/azdo-hook
  onprem:
    kind: azdo
    api_url: https://devops.corp.internal/tfs/DefaultCollection
    projects: ["*"]
    token_file: /etc/azdo-bearer
    auth_scheme: bearer
workflows:
  azdo-work:
    tracker: azdo
    azdo_project: myorg/Alpha
    vars: [issue]
    issue: issue
    steps:
      - id: work
        title: "Work {{.issue}}"
        pool: dev
        prompt: "Do {{.issue}}"
triggers:
  azdo-intake:
    when:
      scan:
        - signal: azdo_issue_no_run
          project: myorg/Alpha
          states: "New, Ready"
          labels: "agent"
          skip_labels: "blocked"
          work_item_types: "User Story, Bug"
          area_path: "Alpha\\Backend"
          poll: 2m
          start: azdo-work
    run:
      workflow: azdo-work
      vars: {issue: "{{.subject}}"}
`)
	boards := c.Identities["boards"]
	assert.Equal(t, config.IdentityAzDO, boards.Kind)
	assert.Equal(t, "https://dev.azure.com/myorg", boards.AzDOBaseURL())
	assert.Equal(t, "Basic", boards.AzDOAuthScheme())
	assert.True(t, boards.CoversAzDOProject("myorg/Alpha"))
	assert.True(t, boards.CoversAzDOProject("Alpha"))
	assert.True(t, boards.CoversAzDOProject("myorg/platform-api"))
	assert.False(t, boards.CoversAzDOProject("otherorg/Alpha"))
	assert.False(t, boards.CoversAzDOProject("myorg/Beta"))

	onprem := c.Identities["onprem"]
	assert.Equal(t, "https://devops.corp.internal/tfs/DefaultCollection", onprem.AzDOBaseURL())
	assert.Equal(t, "Bearer", onprem.AzDOAuthScheme())
	assert.True(t, onprem.CoversAzDOProject("Anything"))

	name, ok := c.IdentityFor([]string{"boards", "onprem"}, "myorg/Alpha")
	assert.True(t, ok)
	assert.Equal(t, "boards", name)

	eps := c.IngestEndpoints()
	require.Len(t, eps, 1)
	assert.Equal(t, config.IngestEndpoint{
		Name: "azdo-boards", Source: config.IngestAzDO, Identity: "boards",
		Path: config.AzDOWebhookPath, Implicit: true,
	}, eps[0])

	assert.Equal(t, "azdo-work", c.Triggers["azdo-intake"].ScanStart(config.SignalAzDOIssueNoRun))
}

func TestAzDOValidationErrors(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		yaml    string
		wantErr string
	}{
		"missing token_file":   {`identities: {b: {kind: azdo, organization: o, projects: [P]}}`, "token_file is required"},
		"missing org and url":  {`identities: {b: {kind: azdo, token_file: /t, projects: [P]}}`, "organization or api_url is required"},
		"missing projects":     {`identities: {b: {kind: azdo, organization: o, token_file: /t}}`, "projects is required"},
		"bad auth_scheme":      {`identities: {b: {kind: azdo, organization: o, projects: [P], token_file: /t, auth_scheme: Raw}}`, "basic or bearer"},
		"azdo fields on token": {`identities: {b: {kind: token, token_file: /t, api_url: https://x.test, organization: o}}`, "for kind azdo"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := config.Parse([]byte(tc.yaml))
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
