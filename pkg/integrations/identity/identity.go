// Package identity mints and caches credentials for configured identities
// (#200): GitHub App installation tokens, Linear App client_credentials
// tokens (#278), and GitHub tokens (#340) and Linear API keys read from
// files. Secrets never come
// from yaml.
package identity

import (
	"context"
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/bradleyfalzon/ghinstallation/v2"
	"github.com/golang-jwt/jwt/v4"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// DefaultAPIURL is the GitHub REST API base.
const DefaultAPIURL = "https://api.github.com"

const githubAPIVersion = "2022-11-28"

func setGitHubHeaders(h http.Header) {
	h.Set("Accept", "application/vnd.github+json")
	h.Set("X-GitHub-Api-Version", githubAPIVersion)
}

// githubGet sends a GitHub REST GET authenticated with bearer and requires 200 OK.
func (m *Minter) githubGet(ctx context.Context, name, apiURL, path, bearer string) ([]byte, error) {
	base := apiURL
	if base == "" {
		base = DefaultAPIURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	setGitHubHeaders(req.Header)
	resp, err := m.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("identity %s: GET %s: %w", name, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("identity %s: %w", name, &HTTPError{
			Op: "GET " + path, Code: resp.StatusCode, Status: resp.Status, Body: strings.TrimSpace(string(body)),
		})
	}
	return body, nil
}

// refreshBefore is how long before expiry a cached token is replaced.
// GitHub tokens live an hour; a session gets at least this much use.
const refreshBefore = 10 * time.Minute

// Token is a credential for one target.
type Token struct {
	Identity string    `json:"identity"`
	Kind     string    `json:"kind"`
	Token    string    `json:"token"`
	Expires  time.Time `json:"expires,omitzero"`
}

// Minter caches installation tokens per identity and owner.
type Minter struct {
	HTTP *http.Client
	Now  func() time.Time

	mu     sync.Mutex
	cache  map[string]Token  // identity/owner -> token
	logins map[string]string // github-token identity -> its login
}

// NewMinter returns a Minter with a 30s HTTP timeout.
func NewMinter() *Minter {
	return &Minter{HTTP: telemetry.HTTPClient("identity", 30*time.Second), Now: time.Now, cache: map[string]Token{}}
}

// Token returns a credential for target (owner/repo for github-app, team
// key for linear) as identity name. The caller has checked the identity
// covers target.
func (m *Minter) Token(ctx context.Context, name string, id config.Identity, target string) (Token, error) {
	switch id.Kind {
	case config.IdentityLinearApp:
		scopes := id.LinearScopes()
		key := name + "/linear-app/" + strings.Join(scopes, ",")
		m.mu.Lock()
		defer m.mu.Unlock()
		now := m.Now()
		if t, ok := m.cache[key]; ok && now.Add(refreshBefore).Before(t.Expires) {
			return t, nil
		}
		t, err := m.mintLinear(ctx, id, scopes, now)
		if err != nil {
			return Token{}, fmt.Errorf("identity %s: %w", name, err)
		}
		t.Identity, t.Kind = name, id.Kind
		m.cache[key] = t
		return t, nil
	case config.IdentityLinear, config.IdentityGitHubToken, config.IdentityToken, config.IdentityAzDO:
		b, err := config.ReadSecret(ctx, id.TokenFile)
		if err != nil {
			return Token{}, fmt.Errorf("identity %s: %w", name, err)
		}
		return Token{Identity: name, Kind: id.Kind, Token: strings.TrimSpace(string(b))}, nil
	case config.IdentityGitHubApp:
		owner, _, _ := strings.Cut(target, "/")
		inst, ok := id.Installations[owner]
		if !ok {
			return Token{}, fmt.Errorf("identity %s: no installation for %s", name, owner)
		}
		key := name + "/" + owner
		m.mu.Lock()
		defer m.mu.Unlock()
		now := m.Now()
		if t, ok := m.cache[key]; ok && now.Add(refreshBefore).Before(t.Expires) {
			return t, nil
		}
		t, err := m.mint(ctx, id, inst)
		if err != nil {
			return Token{}, fmt.Errorf("identity %s: %w", name, err)
		}
		t.Identity, t.Kind = name, id.Kind
		m.cache[key] = t
		return t, nil
	}
	return Token{}, fmt.Errorf("identity %s: unknown kind %q", name, id.Kind)
}

// Forget drops cached tokens and logins, e.g. after a reload changed keys.
func (m *Minter) Forget() {
	m.mu.Lock()
	m.cache = map[string]Token{}
	m.logins = nil
	m.mu.Unlock()
}

// Drop forgets name's cached tokens, e.g. after the API refused one.
func (m *Minter) Drop(name string) {
	m.mu.Lock()
	for k := range m.cache {
		if strings.HasPrefix(k, name+"/") {
			delete(m.cache, k)
		}
	}
	m.mu.Unlock()
}

// Renew answers a caller whose token (stale) the API refused. For a
// linear-app the cache is checked first: when it already holds a
// different token, another caller renewed and that one is returned, so
// sessions that all hold the same dead token cause one mint, not one
// each (#866). Otherwise the cache is dropped and a token minted. Other
// kinds return their current token, which asking again does not change.
func (m *Minter) Renew(ctx context.Context, name string, id config.Identity, target, stale string) (Token, error) {
	if id.Kind != config.IdentityLinearApp {
		return m.Token(ctx, name, id, target)
	}
	scopes := id.LinearScopes()
	key := name + "/linear-app/" + strings.Join(scopes, ",")
	m.mu.Lock()
	defer m.mu.Unlock()
	if t, ok := m.cache[key]; ok && t.Token != stale {
		return t, nil
	}
	t, err := m.mintLinear(ctx, id, scopes, m.Now())
	if err != nil {
		return Token{}, fmt.Errorf("identity %s: %w", name, err)
	}
	t.Identity, t.Kind = name, id.Kind
	m.cache[key] = t
	return t, nil
}

// Login returns the GitHub login an identity acts as, cached until
// Forget: GET /user for a github-token (#340), "<slug>[bot]" from GET
// /app for a github-app (#402). A configured slug answers without a call,
// and is how a github-token holding an installation token (which GET /user
// refuses with 403) names itself (JOB-108). Its comments are filtered so
// they are not delivered back to itself.
func (m *Minter) Login(ctx context.Context, name string, id config.Identity) (string, error) {
	if !config.IsGitHub(id.Kind) {
		return "", fmt.Errorf("identity %s: login is for GitHub identities, not %s", name, id.Kind)
	}
	m.mu.Lock()
	l, ok := m.logins[name]
	m.mu.Unlock()
	if ok {
		return l, nil
	}
	if id.Slug != "" {
		l := strings.TrimSuffix(id.Slug, "[bot]") + "[bot]"
		m.mu.Lock()
		if m.logins == nil {
			m.logins = map[string]string{}
		}
		m.logins[name] = l
		m.mu.Unlock()
		return l, nil
	}
	path, auth := "/user", ""
	if id.Kind == config.IdentityGitHubApp {
		jwt, err := JWTFor(id, m.Now())
		if err != nil {
			return "", fmt.Errorf("identity %s: %w", name, err)
		}
		path, auth = "/app", jwt
	} else {
		tok, err := m.Token(ctx, name, id, "")
		if err != nil {
			return "", err
		}
		if strings.HasPrefix(tok.Token, "ghs_") {
			return "", fmt.Errorf("identity %s: its token is a GitHub App installation token, which cannot read GET /user; set slug to the App's slug", name)
		}
		auth = tok.Token
	}
	body, err := m.githubGet(ctx, name, id.APIURL, path, auth)
	if err != nil {
		return "", err
	}
	var u struct {
		Login string `json:"login"`
		Slug  string `json:"slug"`
	}
	if err := json.Unmarshal(body, &u); err != nil {
		return "", fmt.Errorf("identity %s: GET %s: %w", name, path, err)
	}
	if id.Kind == config.IdentityGitHubApp && u.Slug != "" {
		u.Login = u.Slug + "[bot]"
	}
	if u.Login == "" {
		return "", fmt.Errorf("identity %s: GET %s: no login", name, path)
	}
	m.mu.Lock()
	if m.logins == nil {
		m.logins = map[string]string{}
	}
	m.logins[name] = u.Login
	m.mu.Unlock()
	return u.Login, nil
}

func (m *Minter) mint(ctx context.Context, id config.Identity, inst int64) (Token, error) {
	pemBytes, err := config.ReadSecret(ctx, id.PrivateKeyFile)
	if err != nil {
		return Token{}, err
	}
	tr, err := ghinstallation.New(tokenTransport{m.HTTP}, id.AppID, inst, pemBytes)
	if err != nil {
		return Token{}, err
	}
	if id.APIURL != "" {
		tr.BaseURL = id.APIURL
	}
	value, err := tr.Token(ctx)
	if err != nil {
		return Token{}, err
	}
	if value == "" {
		return Token{}, fmt.Errorf("installation %d token: empty token", inst)
	}
	expires, _, err := tr.Expiry()
	if err != nil {
		return Token{}, err
	}
	return Token{Token: value, Expires: expires}, nil
}

// ghinstallation calls RoundTrip directly. Keep our timeout, response limit and outage classification.
type tokenTransport struct{ client *http.Client }

func (t tokenTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	setGitHubHeaders(req.Header)
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusCreated {
		return nil, &HTTPError{Op: "installation token", Code: resp.StatusCode, Status: resp.Status, Body: strings.TrimSpace(string(body))}
	}
	// A JSON null would leave the library's token pointer nil.
	if !strings.HasPrefix(strings.TrimSpace(string(body)), "{") {
		return nil, errors.New("invalid installation token response")
	}
	resp.Body = io.NopCloser(strings.NewReader(string(body)))
	return resp, nil
}

// DefaultLinearTokenURL is Linear's OAuth token endpoint.
const DefaultLinearTokenURL = "https://api.linear.app/oauth/token"

// mintLinear gets an app token with the OAuth client_credentials grant
// (#278). Error bodies are included (Linear returns error and
// error_description), never the secret or a token.
func (m *Minter) mintLinear(ctx context.Context, id config.Identity, scopes []string, now time.Time) (Token, error) {
	cid, err := config.ReadSecret(ctx, id.ClientIDFile)
	if err != nil {
		return Token{}, err
	}
	secret, err := config.ReadSecret(ctx, id.ClientSecretFile)
	if err != nil {
		return Token{}, err
	}
	u := id.TokenURL
	if u == "" {
		u = DefaultLinearTokenURL
	}
	cfg := clientcredentials.Config{
		ClientID: strings.TrimSpace(string(cid)), ClientSecret: strings.TrimSpace(string(secret)),
		TokenURL: u, AuthStyle: oauth2.AuthStyleInParams,
		// Linear uses commas instead of the OAuth space delimiter.
		Scopes: []string{strings.Join(scopes, ",")},
	}
	tok, err := cfg.Token(context.WithValue(ctx, oauth2.HTTPClient, m.HTTP))
	if err != nil {
		var re *oauth2.RetrieveError
		if errors.As(err, &re) {
			return Token{}, &HTTPError{Op: "linear app token", Code: re.Response.StatusCode, Status: re.Response.Status, Body: strings.TrimSpace(re.ErrorCode + " " + re.ErrorDescription)}
		}
		return Token{}, err
	}
	t := Token{Token: tok.AccessToken}
	// Anchor the wire lifetime to the minter's clock, not the library's wall clock.
	if seconds, ok := tok.Extra("expires_in").(float64); ok && seconds > 0 {
		t.Expires = now.Add(time.Duration(seconds) * time.Second)
	}
	return t, nil
}

// JWTFor signs an App JWT for a github-app identity, reading its key
// file. Used for App-level APIs such as webhook deliveries (#335).
func JWTFor(id config.Identity, now time.Time) (string, error) {
	if id.Kind != config.IdentityGitHubApp {
		return "", fmt.Errorf("app jwt: kind %s is not %s", id.Kind, config.IdentityGitHubApp)
	}
	b, err := config.ReadSecret(context.Background(), id.PrivateKeyFile)
	if err != nil {
		return "", err
	}
	key, err := jwt.ParseRSAPrivateKeyFromPEM(b)
	if err != nil {
		return "", err
	}
	return AppJWT(id.AppID, key, now)
}

// AppJWT signs the RS256 JWT a GitHub App uses to request installation
// tokens. iat is backdated 60s for clock drift; GitHub caps exp at 10m.
func AppJWT(appID int64, key *rsa.PrivateKey, now time.Time) (string, error) {
	return ghinstallation.NewRSASigner(jwt.SigningMethodRS256, key).Sign(jwt.RegisteredClaims{
		IssuedAt: jwt.NewNumericDate(now.Add(-time.Minute)), ExpiresAt: jwt.NewNumericDate(now.Add(9 * time.Minute)), Issuer: fmt.Sprint(appID),
	})
}
