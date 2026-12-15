package tracker_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const identityYAML = `
projects:
  js: {identities: [elee]}
  other: {}
agents:
  a: {command: x}
pools:
  dev: {project: js, agent: a, dir: /tmp}
  linear: {project: js, agent: a, dir: /tmp, identities: [lin]}
identities:
  elee:
    kind: github-app
    app_id: 1
    private_key_file: %[1]s/key.pem
    installations: {gfx-labs: 11}
    repos: ["gfx-labs/*"]
  second:
    kind: github-app
    app_id: 2
    private_key_file: %[1]s/key.pem
    installations: {acme: 22}
    repos: [acme/site]
  lin:
    kind: linear
    token_file: %[1]s/linear
    workspace: acme
    teams: [ENG]
`

// TestIdentityToken: sessions get tokens only through their project and
// pool identities, each repo resolves its own identity, and an uncovered
// target is refused as forbidden (#200).
func TestIdentityToken(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteText(t, filepath.Join(dir, "key.pem"), "dummy-key\n")
	testutil.WriteText(t, filepath.Join(dir, "linear"), "lin_api_1\n")
	cfg, err := config.Parse(fmt.Appendf(nil, identityYAML, dir))
	require.NoError(t, err)
	h := newTrackerHarness(t, cfg)
	exp := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	var mints atomic.Int32
	h.creds.tokenFn = func(_ context.Context, name string, id config.Identity, _ string) (rpc.IdentityTokenResult, error) {
		if id.Kind == config.IdentityLinear {
			return rpc.IdentityTokenResult{Token: "lin_api_1"}, nil
		}
		mints.Add(1)
		for _, inst := range id.Installations {
			return rpc.IdentityTokenResult{Token: fmt.Sprintf("ghs-%d", inst), Expires: exp}, nil
		}
		return rpc.IdentityTokenResult{}, fmt.Errorf("no install for %s", name)
	}
	ctx := t.Context()

	dev := tracker.Caller{Actor: "s1", Project: "js", Pool: "dev"}
	r, err := h.svc.IdentityToken(ctx, dev, rpc.IdentityParams{Target: "gfx-labs/jobshop"})
	require.NoError(t, err)
	assert.Equal(t, rpc.IdentityTokenResult{Identity: "elee", Kind: config.IdentityGitHubApp, Token: "ghs-11", Expires: exp}, r)

	for _, tc := range []struct {
		sc     tracker.Caller
		target string
	}{
		{dev, "acme/site"},
		{dev, "ENG"},
		{tracker.Caller{Actor: "s2", Project: "other"}, "gfx-labs/jobshop"},
		{dev, "someone/else"},
	} {
		_, err := h.svc.IdentityToken(ctx, tc.sc, rpc.IdentityParams{Target: tc.target})
		require.Error(t, err, tc.target)
		assert.ErrorIs(t, err, rpc.ErrForbidden, tc.target)
		assert.Contains(t, err.Error(), "no identity covers "+tc.target)
	}

	lin := tracker.Caller{Actor: "s3", Project: "js", Pool: "linear"}
	r, err = h.svc.IdentityToken(ctx, lin, rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, "lin_api_1", r.(rpc.IdentityTokenResult).Token)

	r, err = h.svc.IdentityCheck(ctx, rpc.IdentityParams{Target: "acme/site"})
	require.NoError(t, err)
	assert.Equal(t, "second", r.(rpc.IdentityCheckResult).Identity)

	infos := h.svc.IdentityList()
	require.Len(t, infos, 3)
	assert.Equal(t, []string{"js"}, infos[0].Projects)
	assert.Equal(t, []string{"linear"}, infos[1].Pools)
	assert.Equal(t, int32(2), mints.Load())
}

// TestLinearAppCheck: identity check reads viewer with Bearer auth,
// fails on credential errors, and never logs the token (#278).
func TestLinearAppCheck(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name, s string) string {
		p := filepath.Join(dir, name)
		testutil.WriteText(t, p, s+"\n")
		return p
	}
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer oauth-tok-1" {
			_, _ = w.Write([]byte(`{"errors":[{"message":"Authentication required"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"viewer":{"id":"u1","name":"elee-agent"}}}`))
	}))
	t.Cleanup(gql.Close)
	yaml := fmt.Sprintf(`
projects: {js: {}}
identities:
  lapp:
    kind: linear-app
    client_id_file: %s
    client_secret_file: %s
    workspace: acme
    teams: [ENG]
`, write("cid", "cid"), write("secret", "good"))
	cfg, err := config.Parse([]byte(yaml))
	require.NoError(t, err)
	h := newTrackerHarness(t, cfg)
	var logs strings.Builder
	h.log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	h.linearURL = gql.URL
	var failCreds atomic.Bool
	h.creds.tokenFn = func(context.Context, string, config.Identity, string) (rpc.IdentityTokenResult, error) {
		if failCreds.Load() {
			return rpc.IdentityTokenResult{}, errors.New("invalid_client")
		}
		return rpc.IdentityTokenResult{Token: "oauth-tok-1"}, nil
	}

	r, err := h.svc.IdentityCheck(t.Context(), rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	res := r.(rpc.IdentityCheckResult)
	assert.Equal(t, "elee-agent", res.Viewer)
	assert.Equal(t, config.IdentityLinearApp, res.Kind)
	_, err = h.svc.IdentityToken(t.Context(), tracker.Caller{Admin: true, Actor: "admin"}, rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	assert.NotContains(t, logs.String(), "oauth-tok-1", "the token is never logged")

	failCreds.Store(true)
	_, err = h.svc.IdentityCheck(t.Context(), rpc.IdentityParams{Target: "ENG"})
	require.ErrorContains(t, err, "invalid_client")
}

// TestIdentityTokenStaleRoutesToRenew: passing Stale calls Renew only for
// Linear identities; GitHub identities ignore Stale.
func TestIdentityTokenStaleRoutesToRenew(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key := filepath.Join(dir, "key")
	testutil.WriteText(t, key, "tok\n")
	cfg, err := config.Parse([]byte("projects: {js: {identities: [lapp, gh]}}\nidentities:\n  lapp:\n    kind: linear-app\n    client_id_file: " +
		key + "\n    client_secret_file: " + key + "\n    workspace: acme\n    teams: [ENG]\n  gh:\n    kind: github-token\n    token_file: " + key + "\n    repos: [acme/app]\n"))
	require.NoError(t, err)
	h := newTrackerHarness(t, cfg)
	var renewed []string
	h.creds.tokenFn = func(_ context.Context, name string, _ config.Identity, _ string) (rpc.IdentityTokenResult, error) {
		return rpc.IdentityTokenResult{Token: name + "-cached"}, nil
	}
	h.creds.renewFn = func(_ context.Context, name string, _ config.Identity, _, stale string) (rpc.IdentityTokenResult, error) {
		renewed = append(renewed, name+":"+stale)
		return rpc.IdentityTokenResult{Token: name + "-fresh"}, nil
	}
	sc := tracker.Caller{Actor: "js-s-1", Project: "js"}

	r, err := h.svc.IdentityToken(t.Context(), sc, rpc.IdentityParams{Target: "ENG", Stale: "old-tok"})
	require.NoError(t, err)
	assert.Equal(t, "lapp-fresh", r.(rpc.IdentityTokenResult).Token)

	r, err = h.svc.IdentityToken(t.Context(), sc, rpc.IdentityParams{Target: "acme/app", Stale: "old-gh"})
	require.NoError(t, err)
	assert.Equal(t, "gh-cached", r.(rpc.IdentityTokenResult).Token)
	assert.Equal(t, []string{"lapp:old-tok"}, renewed)
}
