package identity_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// FakeGitHub serves POST /app/installations/<id>/access_tokens with a
// token naming the installation and a count, and checks the JWT shape.
func fakeGitHub(t *testing.T, ttl time.Duration, now func() time.Time) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if r.Method != http.MethodPost || !strings.HasPrefix(auth, "Bearer ") || strings.Count(auth, ".") != 2 {
			http.Error(w, "bad request", http.StatusUnauthorized)
			return
		}
		inst := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/app/installations/"), "/access_tokens")
		c := n.Add(1)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"token":"tok-` + inst + `-` + strconv.Itoa(int(c)) + `","expires_at":"` + now().Add(ttl).UTC().Format(time.RFC3339) + `"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

// WriteKey writes a fresh RSA key in PKCS1 PEM and returns its path.
func WriteKey(t *testing.T) string {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p := filepath.Join(t.TempDir(), "app.pem")
	testutil.WriteFile(t, p, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k)}), 0o600)
	return p
}

// TestMinterCachesAndRefreshes: a token is reused until 10m before
// expiry, then minted again; installations are cached separately.
func TestMinterCachesAndRefreshes(t *testing.T) {
	now := time.Date(2026, 11, 3, 6, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	srv, calls := fakeGitHub(t, time.Hour, clock)
	id := config.Identity{
		Kind: config.IdentityGitHubApp, AppID: 1, PrivateKeyFile: config.SecretPath(WriteKey(t)), APIURL: srv.URL,
		Installations: map[string]int64{"a": 11, "b": 22}, Repos: []string{"a/*", "b/x"},
	}
	m := identity.NewMinter()
	m.Now = clock
	ctx := t.Context()

	t1, err := m.Token(ctx, "app", id, "a/one")
	require.NoError(t, err)
	assert.Equal(t, "tok-11-1", t1.Token)
	t2, err := m.Token(ctx, "app", id, "a/two")
	require.NoError(t, err)
	assert.Equal(t, t1.Token, t2.Token, "same owner reuses the installation token")
	tb, err := m.Token(ctx, "app", id, "b/x")
	require.NoError(t, err)
	assert.Equal(t, "tok-22-2", tb.Token)

	now = now.Add(49 * time.Minute)
	t3, err := m.Token(ctx, "app", id, "a/one")
	require.NoError(t, err)
	assert.Equal(t, "tok-11-1", t3.Token, "11m left: still cached")
	now = now.Add(2 * time.Minute)
	t4, err := m.Token(ctx, "app", id, "a/one")
	require.NoError(t, err)
	assert.Equal(t, "tok-11-3", t4.Token, "under 10m left: refreshed")
	assert.Equal(t, int32(3), calls.Load())
}

func TestMinterErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"message":"Bad credentials"}`, http.StatusUnauthorized)
	}))
	t.Cleanup(srv.Close)
	id := config.Identity{Kind: config.IdentityGitHubApp, AppID: 1, PrivateKeyFile: config.SecretPath(WriteKey(t)), APIURL: srv.URL, Installations: map[string]int64{"a": 1}, Repos: []string{"a/*"}}
	_, err := identity.NewMinter().Token(t.Context(), "app", id, "a/b")
	require.ErrorContains(t, err, "Bad credentials")

	lin := filepath.Join(t.TempDir(), "lin")
	testutil.WriteText(t, lin, "lin_api_x\n")
	tok, err := identity.NewMinter().Token(t.Context(), "lin", config.Identity{Kind: config.IdentityLinear, TokenFile: config.SecretPath(lin)}, "ENG")
	require.NoError(t, err)
	assert.Equal(t, "lin_api_x", tok.Token)
}

// TestGitHubTokenLogin: the PAT is read from its file, sent as the
// bearer token to GET /user, and the login is cached.
func TestGitHubTokenLogin(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/user" || r.Header.Get("Authorization") != "Bearer ghp_x" {
			http.Error(w, `{"message":"Bad credentials"}`, http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"login":"alice"}`))
	}))
	t.Cleanup(srv.Close)
	pat := filepath.Join(t.TempDir(), "pat")
	testutil.WriteText(t, pat, "ghp_x\n")
	id := config.Identity{Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"a/*"}, APIURL: srv.URL}
	m := identity.NewMinter()
	tok, err := m.Token(t.Context(), "me", id, "a/b")
	require.NoError(t, err)
	assert.Equal(t, "ghp_x", tok.Token)
	assert.Equal(t, config.IdentityGitHubToken, tok.Kind)
	for range 2 {
		l, err := m.Login(t.Context(), "me", id)
		require.NoError(t, err)
		assert.Equal(t, "alice", l)
	}
	assert.Equal(t, int32(1), calls.Load())

	testutil.WriteText(t, pat, "wrong")
	m.Forget()
	_, err = m.Login(t.Context(), "me", id)
	require.ErrorContains(t, err, "Bad credentials")
}

// fakeLinearOAuth serves Linear's client_credentials token endpoint. The
// client secret must be "good".
func fakeLinearOAuth(t *testing.T, ttl time.Duration) (*httptest.Server, *atomic.Int32, *atomic.Value) {
	t.Helper()
	var n atomic.Int32
	var scope atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost || r.ParseForm() != nil || r.PostForm.Get("grant_type") != "client_credentials" {
			http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
			return
		}
		if r.PostForm.Get("client_id") != "cid" || r.PostForm.Get("client_secret") != "good" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client","error_description":"Client authentication failed"}`))
			return
		}
		scope.Store(r.PostForm.Get("scope"))
		c := n.Add(1)
		_, _ = w.Write([]byte(`{"access_token":"lin_oauth_` + strconv.Itoa(int(c)) + `","token_type":"Bearer","expires_in":` + strconv.Itoa(int(ttl.Seconds())) + `}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &n, &scope
}

func writeFile(t *testing.T, name, s string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	testutil.WriteText(t, p, s+"\n")
	return p
}

// TestLinearApp: client_credentials mint, cache hit, refresh under 10m
// left, and a bad secret error that names neither secret nor token.
func TestLinearApp(t *testing.T) {
	now := time.Date(2026, 11, 4, 6, 0, 0, 0, time.UTC)
	srv, calls, scope := fakeLinearOAuth(t, 24*time.Hour)
	id := config.Identity{
		Kind: config.IdentityLinearApp, ClientIDFile: config.SecretPath(writeFile(t, "id", "cid")),
		ClientSecretFile: config.SecretPath(writeFile(t, "secret", "good")), TokenURL: srv.URL, Workspace: "acme", Teams: []string{"ENG"},
	}
	m := identity.NewMinter()
	m.Now = func() time.Time { return now }
	ctx := t.Context()

	t1, err := m.Token(ctx, "lapp", id, "ENG")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_1", t1.Token)
	assert.Equal(t, now.Add(24*time.Hour), t1.Expires)
	assert.Equal(t, "read,write,issues:create,comments:create", scope.Load(), "default scopes")

	now = now.Add(23*time.Hour + 49*time.Minute)
	t2, err := m.Token(ctx, "lapp", id, "ENG")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_1", t2.Token, "11m left: cached")
	now = now.Add(2 * time.Minute)
	t3, err := m.Token(ctx, "lapp", id, "ENG")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_2", t3.Token, "under 10m left: refreshed")

	// Another scope set is a separate cache entry.
	id.Scopes = []string{"read"}
	t4, err := m.Token(ctx, "lapp", id, "ENG")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_3", t4.Token)
	assert.Equal(t, "read", scope.Load())
	assert.Equal(t, int32(3), calls.Load())

	bad := id
	bad.ClientSecretFile = config.SecretPath(writeFile(t, "bad", "s3cret-wrong"))
	_, err = identity.NewMinter().Token(ctx, "lapp", bad, "ENG")
	require.ErrorContains(t, err, "invalid_client")
	assert.NotContains(t, err.Error(), "s3cret-wrong")
	assert.NotContains(t, err.Error(), "lin_oauth")
}

// TestGitHubAppLogin: an App's login is its slug plus [bot], from GET
// /app with the App JWT (#402).
func TestGitHubAppLogin(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/app" || strings.Count(r.Header.Get("Authorization"), ".") != 2 {
			http.Error(w, "bad", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"slug":"my-app"}`))
	}))
	t.Cleanup(srv.Close)
	id := config.Identity{Kind: config.IdentityGitHubApp, AppID: 7, PrivateKeyFile: config.SecretPath(WriteKey(t)), APIURL: srv.URL}
	l, err := identity.NewMinter().Login(t.Context(), "app", id)
	require.NoError(t, err)
	assert.Equal(t, "my-app[bot]", l)
}

// TestGitHubTokenSlugLogin (JOB-108): a github-token that holds an
// installation token cannot read GET /user (403), so it names itself with
// slug, and without one the error says so instead of showing the 403.
func TestGitHubTokenSlugLogin(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, `{"message":"Resource not accessible by integration"}`, http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	pat := filepath.Join(t.TempDir(), "tok")
	testutil.WriteText(t, pat, "ghs_x\n")
	id := config.Identity{Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"a/*"}, APIURL: srv.URL}
	m := identity.NewMinter()

	_, err := m.Login(t.Context(), "me", id)
	require.ErrorContains(t, err, "set slug")
	assert.Zero(t, calls.Load(), "no request for a token GET /user refuses")

	id.Slug = "my-app"
	for range 2 {
		l, err := m.Login(t.Context(), "me", id)
		require.NoError(t, err)
		assert.Equal(t, "my-app[bot]", l)
	}
	id.Slug = "other[bot]"
	m.Forget()
	l, err := m.Login(t.Context(), "me", id)
	require.NoError(t, err)
	assert.Equal(t, "other[bot]", l)
	assert.Zero(t, calls.Load())
}

// TestLinearAppRenew (#866): another mint for the same Linear app revokes
// the cached token, so a token the API refused is replaced at once, and
// callers that all hold the same refused token cause one mint.
func TestLinearAppRenew(t *testing.T) {
	now := time.Date(2026, 11, 6, 8, 0, 0, 0, time.UTC)
	srv, calls, _ := fakeLinearOAuth(t, 30*24*time.Hour)
	id := config.Identity{
		Kind: config.IdentityLinearApp, ClientIDFile: config.SecretPath(writeFile(t, "id", "cid")),
		ClientSecretFile: config.SecretPath(writeFile(t, "secret", "good")), TokenURL: srv.URL, Workspace: "acme", Teams: []string{"ENG"},
	}
	m := identity.NewMinter()
	m.Now = func() time.Time { return now }
	ctx := t.Context()

	t1, err := m.Token(ctx, "lapp", id, "ENG")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_1", t1.Token)

	// The cache holds a different token than the refused one: it answers.
	got, err := m.Renew(ctx, "lapp", id, "ENG", "some-older-token")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_1", got.Token)
	assert.Equal(t, int32(1), calls.Load())

	// The cache holds the refused one: mint, and keep the result cached.
	got, err = m.Renew(ctx, "lapp", id, "ENG", "lin_oauth_1")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_2", got.Token)
	again, err := m.Renew(ctx, "lapp", id, "ENG", "lin_oauth_1")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_2", again.Token, "a second caller with the same refused token")
	cur, err := m.Token(ctx, "lapp", id, "ENG")
	require.NoError(t, err)
	assert.Equal(t, "lin_oauth_2", cur.Token)
	assert.Equal(t, int32(2), calls.Load())

	// A bad secret is an error naming neither secret nor token.
	bad := id
	bad.ClientSecretFile = config.SecretPath(writeFile(t, "bad", "s3cret-wrong"))
	_, err = m.Renew(ctx, "lapp", bad, "ENG", "lin_oauth_2")
	require.ErrorContains(t, err, "invalid_client")
	assert.NotContains(t, err.Error(), "s3cret-wrong")

	// A static key does not change by asking again.
	lin := writeFile(t, "lin", "lin_api_static")
	st, err := m.Renew(ctx, "lin", config.Identity{Kind: config.IdentityLinear, TokenFile: config.SecretPath(lin)}, "ENG", "lin_api_static")
	require.NoError(t, err)
	assert.Equal(t, "lin_api_static", st.Token)
}

func TestOutageClassification(t *testing.T) {
	t.Parallel()
	http401 := &identity.HTTPError{Op: "installation 1 token", Code: 401, Status: "401 Unauthorized", Body: "Bad credentials"}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"401", http401, true},
		{"wrapped 401", fmt.Errorf("identity app: %w", http401), true},
		{"403 bad credentials", &identity.HTTPError{Code: 403, Body: "Bad credentials"}, true},
		{"403 rate limit", &identity.HTTPError{Code: 403, Body: "API rate limit exceeded"}, false},
		{"422 from the token provider", &identity.HTTPError{Code: 422}, false},
		{"404", &identity.HTTPError{Code: 404}, false},
		{"502", &identity.HTTPError{Code: 502}, true},
		{"secret command", fmt.Errorf("identity gh: %w", &config.SecretError{}), true},
		{"missing token file", fmt.Errorf("identity gh: %w", os.ErrNotExist), true},
		{"unreachable", &net.OpError{Op: "dial", Err: errors.New("connection refused")}, true},
		{"cancelled", context.Canceled, false},
		{"plain", errors.New("identity app: no installation for acme"), false},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, identity.Outage(c.err), c.name)
	}
}

// TestProbe: a probe forgets the cache, mints again and reads
// /rate_limit with the new token, so it fails while GitHub refuses it.
func TestProbe(t *testing.T) {
	var status atomic.Int32
	status.Store(http.StatusUnauthorized)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rate_limit" || r.Header.Get("Authorization") != "Bearer ghp_x" {
			http.Error(w, "bad", http.StatusUnauthorized)
			return
		}
		w.WriteHeader(int(status.Load()))
	}))
	t.Cleanup(srv.Close)
	tok := filepath.Join(t.TempDir(), "tok")
	id := config.Identity{Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(tok), APIURL: srv.URL, Repos: []string{"a/*"}}
	m := identity.NewMinter()

	err := m.Probe(t.Context(), "gh", id, "a/b")
	assert.True(t, identity.Outage(err), "no token file: %v", err)

	require.NoError(t, os.WriteFile(tok, []byte("ghp_x\n"), 0o600))
	err = m.Probe(t.Context(), "gh", id, "a/b")
	require.ErrorContains(t, err, "401")
	assert.True(t, identity.Outage(err))

	status.Store(http.StatusOK)
	require.NoError(t, m.Probe(t.Context(), "gh", id, "a/b"))
}

// A cached token is kept until the API refuses it, then read again.
func TestHostToken(t *testing.T) {
	t.Setenv("GH_TOKEN", "first")
	var h identity.HostToken
	tok, err := h.Token(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "first", tok)

	t.Setenv("GH_TOKEN", "second")
	tok, err = h.Token(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "first", tok, "cached")

	tok, err = h.Renew(t.Context(), "other")
	require.NoError(t, err)
	assert.Equal(t, "first", tok, "a different stale token leaves the cache")

	tok, err = h.Renew(t.Context(), "first")
	require.NoError(t, err)
	assert.Equal(t, "second", tok)
}

func TestTokenIdentity(t *testing.T) {
	t.Parallel()
	tokPath := writeFile(t, "jira", "  jira-secret-token  ")
	id := config.Identity{
		Kind:       config.IdentityToken,
		TokenFile:  config.SecretPath(tokPath),
		APIURL:     "https://acme.atlassian.net/rest/api/3",
		AuthScheme: "Basic",
		Targets:    []string{"PROJ-*"},
	}
	m := identity.NewMinter()
	ctx := t.Context()

	tok, err := m.Token(ctx, "jira", id, "PROJ-1")
	require.NoError(t, err)
	assert.Equal(t, "jira", tok.Identity)
	assert.Equal(t, config.IdentityToken, tok.Kind)
	assert.Equal(t, "jira-secret-token", tok.Token)
	assert.True(t, tok.Expires.IsZero())

	renewed, err := m.Renew(ctx, "jira", id, "PROJ-1", "jira-secret-token")
	require.NoError(t, err)
	assert.Equal(t, "jira-secret-token", renewed.Token)

	require.NoError(t, m.Probe(ctx, "jira", id, "PROJ-1"))

	missing := id
	missing.TokenFile = config.SecretPath(filepath.Join(t.TempDir(), "missing"))
	_, err = m.Token(ctx, "jira", missing, "")
	require.Error(t, err)
	assert.True(t, identity.Outage(err))
}
