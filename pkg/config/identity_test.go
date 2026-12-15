package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
)

func TestIdentityConfig(t *testing.T) {
	ok := `
projects:
  js: {identities: [gh]}
identities:
  gh: {kind: github-app, app_id: 1, private_key_file: /k, installations: {gfx-labs: 5}, repos: ["gfx-labs/*"]}
  lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG]}
`
	c := config.MustParseConfig(t, ok)
	n, found := c.IdentityFor([]string{"gh", "lin"}, "gfx-labs/jobshop")
	assert.True(t, found)
	assert.Equal(t, "gh", n)
	n, _ = c.IdentityFor([]string{"gh", "lin"}, "ENG")
	assert.Equal(t, "lin", n)
	_, found = c.IdentityFor([]string{"gh"}, "other/jobshop")
	assert.False(t, found)

	c, err := config.Parse([]byte("identities: {lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG], api_url: \"http://127.0.0.1:1/graphql\"}}"))
	require.NoError(t, err, "a Linear identity may set its GraphQL endpoint")
	assert.Equal(t, "http://127.0.0.1:1/graphql", c.Identities["lin"].APIURL)

	for name, bad := range map[string]string{
		"unknown kind":       "identities: {x: {kind: gitlab}}",
		"no installations":   "identities: {x: {kind: github-app, app_id: 1, private_key_file: /k, repos: [a/b]}}",
		"inline token":       "identities: {x: {kind: linear, token: abc}}",
		"mixed fields":       "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], app_id: 3}}",
		"unknown in project": "projects: {js: {identities: [nope]}}",
	} {
		_, err := config.Parse([]byte(bad))
		assert.Error(t, err, name)
	}
}

func TestGitHubTokenConfig(t *testing.T) {
	c := config.MustParseConfig(t, `
identities:
  me: {kind: github-token, token_file: /pat, repos: ["me/*"]}
  lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG], webhook_secret_file: /ws}
`)
	n, ok := c.IdentityFor(c.IdentityNames(), "me/proj")
	assert.True(t, ok)
	assert.Equal(t, "me", n)
	_, ok = c.IdentityFor(c.IdentityNames(), "other/proj")
	assert.False(t, ok)
	assert.Equal(t, config.SecretPath("/ws"), c.Identities["lin"].WebhookSecretFile)
	eps := c.IngestEndpoints()
	require.Len(t, eps, 1, "a Linear API key's webhook secret gets an endpoint")
	assert.Equal(t, "lin", eps[0].Identity)
	_, err := config.Parse([]byte(`
identities:
  lin: {kind: linear, token_file: /t, workspace: w, teams: [ENG], webhook_secret_file: /ws}
ingest:
  endpoints: [{name: ws, source: linear, identity: lin}]
`))
	require.NoError(t, err, "an endpoint may name a linear identity")
	for name, bad := range map[string]string{
		"no token":        "identities: {x: {kind: github-token, repos: [a/b]}}",
		"no repos":        "identities: {x: {kind: github-token, token_file: /p}}",
		"bad glob":        "identities: {x: {kind: github-token, token_file: /p, repos: [\"[\"]}}",
		"installations":   "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], installations: {a: 1}}}",
		"app_id":          "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], app_id: 1}}",
		"teams":           "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], teams: [A]}}",
		"webhook secret":  "identities: {x: {kind: github-token, token_file: /p, repos: [a/b], webhook_secret_file: /s}}",
		"app with secret": "identities: {x: {kind: github-app, app_id: 1, private_key_file: /k, installations: {a: 1}, repos: [a/b], webhook_secret_file: /s}}",
		"linear repos":    "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], repos: [a/b]}}",
		"linear slug":     "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], slug: app}}",
	} {
		_, err := config.Parse([]byte(bad))
		assert.Error(t, err, name)
	}
}

func TestLinearAppConfig(t *testing.T) {
	c := config.MustParseConfig(t, `identities: {la: {kind: linear-app, client_id_file: /i, client_secret_file: /s, workspace: w, teams: [ENG]}}`)
	n, ok := c.IdentityFor(c.IdentityNames(), "ENG")
	assert.True(t, ok)
	assert.Equal(t, "la", n)
	assert.Equal(t, config.DefaultLinearAppScopes, c.Identities["la"].LinearScopes())
	assert.Equal(t, []string{"ENG"}, c.ActivityTeams())
	for name, bad := range map[string]string{
		"no secret":    "identities: {x: {kind: linear-app, client_id_file: /i, workspace: w, teams: [A]}}",
		"token_file":   "identities: {x: {kind: linear-app, client_id_file: /i, client_secret_file: /s, token_file: /t, workspace: w, teams: [A]}}",
		"comma scopes": "identities: {x: {kind: linear-app, client_id_file: /i, client_secret_file: /s, workspace: w, teams: [A], scopes: [\"read,write\"]}}",
		"app on key":   "identities: {x: {kind: linear, token_file: /t, workspace: w, teams: [A], client_id_file: /i}}",
	} {
		_, err := config.Parse([]byte(bad))
		assert.Error(t, err, name)
	}
}
