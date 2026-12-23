package config

import (
	"errors"
	"fmt"
	"maps"
	"net/url"
	"path"
	"slices"
	"strings"
)

// Identity kinds.
const (
	IdentityGitHubApp = "github-app"
	IdentityLinear    = "linear"
	// IdentityLinearApp is a Linear OAuth app that mints its own tokens
	// with client_credentials (#278).
	IdentityLinearApp = "linear-app"
	// IdentityGitHubToken is a personal access token, for running jobshop
	// as a user instead of an App (#340).
	IdentityGitHubToken = "github-token"
	// IdentityToken is a provider-agnostic token-authenticated identity for
	// third-party APIs (Jira, Azure DevOps, GitLab, etc.).
	IdentityToken = "token"
	// IdentityAzDO is an Azure DevOps Boards identity (PAT or Entra ID token).
	IdentityAzDO = "azdo"
)

// IsGitHub reports whether kind is a GitHub identity (App or token).
func IsGitHub(kind string) bool { return kind == IdentityGitHubApp || kind == IdentityGitHubToken }

// DefaultLinearAppScopes are requested when a linear-app sets none.
var DefaultLinearAppScopes = []string{"read", "write", "issues:create", "comments:create"}

// IsLinear reports whether kind is a Linear identity (key or app).
func IsLinear(kind string) bool { return kind == IdentityLinear || kind == IdentityLinearApp }

// IsAzDO reports whether kind is an Azure DevOps identity.
func IsAzDO(kind string) bool { return kind == IdentityAzDO }

// Identity is a credential jobshop acts as, and what it may act on (#200).
// Secrets come only from files; the yaml holds paths.
type Identity struct {
	Kind string `yaml:"kind"`
	// GitHub App: AppID, PrivateKeyFile (PEM), Installations maps an
	// owner (user or org) to its installation id, Repos are owner/repo
	// globs (path.Match) the identity covers. APIURL defaults to
	// https://api.github.com (tests point it at a fake).
	AppID          int64            `yaml:"app_id"`
	PrivateKeyFile Secret           `yaml:"private_key_file"`
	Installations  map[string]int64 `yaml:"installations"`
	Repos          []string         `yaml:"repos"`
	APIURL         string           `yaml:"api_url"`
	// GitHub token (#340): TokenFile holds the PAT; Repos and APIURL as
	// for an App, no installations. Slug is the App's slug for a token
	// that is really an installation token (a command secret that mints
	// one): GET /user is refused for it, so the self login is
	// "<slug>[bot]" (JOB-108). An App identity may set it to skip GET /app.
	Slug string `yaml:"slug"`
	// Linear: TokenFile holds the API key, Workspace names the workspace,
	// Teams are the team keys covered ("*" for all). APIURL is the GraphQL
	// endpoint, default https://api.linear.app/graphql (tests point it at a
	// fake).
	TokenFile Secret   `yaml:"token_file"`
	Workspace string   `yaml:"workspace"`
	Teams     []string `yaml:"teams"`
	// Linear App (#278): ClientIDFile and ClientSecretFile hold the OAuth
	// app credentials; Scopes default to DefaultLinearAppScopes. TokenURL
	// defaults to Linear's token endpoint (tests point it at a fake).
	ClientIDFile     Secret   `yaml:"client_id_file"`
	ClientSecretFile Secret   `yaml:"client_secret_file"`
	Scopes           []string `yaml:"scopes"`
	TokenURL         string   `yaml:"token_url"`
	// WebhookSecretFile holds the Linear webhook signing secret (#300):
	// the App's, or a workspace webhook's for kind linear (#340), or an
	// optional webhook secret for kind token.
	WebhookSecretFile Secret `yaml:"webhook_secret_file"`
	// Token identity: TokenFile and APIURL are required; AuthScheme defaults
	// to "Bearer" ("Raw" sends the token without a prefix), AuthHeader
	// defaults to "Authorization", and Targets are optional globs/keys
	// matched by CoversTarget.
	AuthScheme string   `yaml:"auth_scheme,omitempty"`
	AuthHeader string   `yaml:"auth_header,omitempty"`
	Targets    []string `yaml:"targets,omitempty"`
	// Azure DevOps Boards (kind: azdo): Organization names the Azure DevOps
	// org (optional when APIURL is set for Azure DevOps Server or tests),
	// Projects are the project names or globs covered ("*" for all).
	// AuthScheme defaults to "Basic" (PAT) or may be "Bearer" (Entra ID).
	Organization string   `yaml:"organization,omitempty"`
	Projects     []string `yaml:"projects,omitempty"`
}

// TokenAuthScheme returns AuthScheme, defaulting to "Bearer".
func (i Identity) TokenAuthScheme() string {
	if s := strings.TrimSpace(i.AuthScheme); s != "" {
		return s
	}
	return "Bearer"
}

// TokenAuthHeader returns AuthHeader, defaulting to "Authorization".
func (i Identity) TokenAuthHeader() string {
	if h := strings.TrimSpace(i.AuthHeader); h != "" {
		return h
	}
	return "Authorization"
}

// TokenAuthValue formats token according to TokenAuthScheme. "Raw"
// (case-insensitive) sends token directly; any other scheme prefixes it
// with "<scheme> ".
func (i Identity) TokenAuthValue(token string) string {
	scheme := i.TokenAuthScheme()
	if strings.EqualFold(scheme, "raw") {
		return token
	}
	return scheme + " " + token
}

// LinearScopes is Scopes or the default set.
func (i Identity) LinearScopes() []string {
	if len(i.Scopes) == 0 {
		return DefaultLinearAppScopes
	}
	return i.Scopes
}

// CoversRepo reports whether a GitHub identity covers owner/repo and, for
// an App, has an installation for its owner.
func (i Identity) CoversRepo(repo string) bool {
	if !IsGitHub(i.Kind) || !RepoPattern.MatchString(repo) {
		return false
	}
	owner, _, _ := strings.Cut(repo, "/")
	if _, ok := i.Installations[owner]; !ok && i.Kind == IdentityGitHubApp {
		return false
	}
	for _, g := range i.Repos {
		if ok, _ := path.Match(g, repo); ok {
			return true
		}
	}
	return false
}

// CoversTeam reports whether a Linear identity covers the team key.
func (i Identity) CoversTeam(team string) bool {
	if !IsLinear(i.Kind) || team == "" {
		return false
	}
	return slices.Contains(i.Teams, team) || slices.Contains(i.Teams, "*")
}

// CoversTarget reports whether a token identity covers target via its
// Targets patterns (path.Match, or "*" for any target).
func (i Identity) CoversTarget(target string) bool {
	if i.Kind != IdentityToken || target == "" {
		return false
	}
	for _, g := range i.Targets {
		if g == "*" {
			return true
		}
		if ok, _ := path.Match(g, target); ok {
			return true
		}
	}
	return false
}

// AzDOBaseURL returns the Azure DevOps organization base URL: APIURL when set,
// otherwise https://dev.azure.com/<organization>.
func (i Identity) AzDOBaseURL() string {
	if u := strings.TrimRight(strings.TrimSpace(i.APIURL), "/"); u != "" {
		return u
	}
	if org := strings.TrimSpace(i.Organization); org != "" {
		return "https://dev.azure.com/" + url.PathEscape(org)
	}
	return ""
}

// AzDOAuthScheme returns "Bearer" when AuthScheme is bearer (case-insensitive),
// else "Basic" (PAT).
func (i Identity) AzDOAuthScheme() string {
	if strings.EqualFold(strings.TrimSpace(i.AuthScheme), "bearer") {
		return "Bearer"
	}
	return "Basic"
}

// CoversAzDOProject reports whether an Azure DevOps identity covers target,
// given as "<org>/<project>" or "<project>".
func (i Identity) CoversAzDOProject(target string) bool {
	if !IsAzDO(i.Kind) {
		return false
	}
	target = strings.TrimSpace(target)
	if target == "" {
		return false
	}
	org, proj := "", target
	if o, p, ok := strings.Cut(target, "/"); ok {
		org, proj = strings.TrimSpace(o), strings.TrimSpace(p)
	}
	if proj == "" {
		return false
	}
	if org != "" && i.Organization != "" && !strings.EqualFold(org, i.Organization) {
		return false
	}
	for _, g := range i.Projects {
		if g == "*" || strings.EqualFold(g, proj) {
			return true
		}
		if ok, _ := path.Match(strings.ToLower(g), strings.ToLower(proj)); ok {
			return true
		}
	}
	return false
}

var identityValidators = map[string]func(Identity) error{
	IdentityGitHubApp:   checkGitHubAppIdentity,
	IdentityGitHubToken: checkGitHubTokenIdentity,
	IdentityLinear:      checkLinearIdentity,
	IdentityLinearApp:   checkLinearAppIdentity,
	IdentityToken:       checkTokenIdentity,
	IdentityAzDO:        checkAzDOIdentity,
}

func checkIdentity(i Identity) error {
	validate, ok := identityValidators[i.Kind]
	if !ok {
		return fmt.Errorf("kind %q must be %q, %q, %q, %q, %q or %q", i.Kind, IdentityGitHubApp, IdentityGitHubToken, IdentityLinear, IdentityLinearApp, IdentityToken, IdentityAzDO)
	}
	return validate(i)
}

func checkGitHubAppIdentity(i Identity) error {
	if i.AppID <= 0 {
		return errors.New("app_id is required")
	}
	if i.PrivateKeyFile.IsZero() {
		return errors.New("private_key_file is required")
	}
	if len(i.Installations) == 0 || len(i.Repos) == 0 {
		return errors.New("installations and repos are required")
	}
	if err := checkGlobs("repos", i.Repos, false); err != nil {
		return err
	}
	if !i.TokenFile.IsZero() || i.Workspace != "" || len(i.Teams) > 0 || i.linearAppSet() || !i.WebhookSecretFile.IsZero() {
		return errors.New("token_file, workspace, teams, webhook_secret_file and client_* are not for kind github-app")
	}
	if i.tokenOnlySet() {
		return errors.New("auth_scheme, auth_header and targets are for kind token")
	}
	if i.azdoSet() {
		return errors.New("organization and projects are for kind azdo")
	}
	return nil
}

func checkGitHubTokenIdentity(i Identity) error {
	if i.TokenFile.IsZero() || len(i.Repos) == 0 {
		return errors.New("token_file and repos are required")
	}
	if err := checkGlobs("repos", i.Repos, false); err != nil {
		return err
	}
	if i.AppID != 0 || !i.PrivateKeyFile.IsZero() || len(i.Installations) > 0 {
		return errors.New("app_id, private_key_file and installations are for kind github-app")
	}
	if i.Workspace != "" || len(i.Teams) > 0 || i.linearAppSet() || !i.WebhookSecretFile.IsZero() {
		return errors.New("workspace, teams, webhook_secret_file and client_* are for Linear kinds")
	}
	if i.tokenOnlySet() {
		return errors.New("auth_scheme, auth_header and targets are for kind token")
	}
	if i.azdoSet() {
		return errors.New("organization and projects are for kind azdo")
	}
	return nil
}

func checkLinearIdentity(i Identity) error {
	if i.TokenFile.IsZero() || i.Workspace == "" || len(i.Teams) == 0 {
		return errors.New("token_file, workspace and teams are required")
	}
	if i.githubSet() {
		return errors.New("app_id, private_key_file, installations, repos and slug are for GitHub kinds")
	}
	if i.linearAppSet() {
		return errors.New("client_id_file, client_secret_file, scopes and token_url are for kind linear-app")
	}
	if i.tokenOnlySet() {
		return errors.New("auth_scheme, auth_header and targets are for kind token")
	}
	if i.azdoSet() {
		return errors.New("organization and projects are for kind azdo")
	}
	return nil
}

func checkLinearAppIdentity(i Identity) error {
	if i.ClientIDFile.IsZero() || i.ClientSecretFile.IsZero() || i.Workspace == "" || len(i.Teams) == 0 {
		return errors.New("client_id_file, client_secret_file, workspace and teams are required")
	}
	if !i.TokenFile.IsZero() {
		return errors.New("token_file is for kind linear; linear-app mints its own token")
	}
	if i.githubSet() {
		return errors.New("app_id, private_key_file, installations, repos and slug are for GitHub kinds")
	}
	if i.tokenOnlySet() {
		return errors.New("auth_scheme, auth_header and targets are for kind token")
	}
	if i.azdoSet() {
		return errors.New("organization and projects are for kind azdo")
	}
	for _, s := range i.Scopes {
		if s == "" || strings.ContainsAny(s, ", ") {
			return fmt.Errorf("scopes: bad scope %q (one per list item)", s)
		}
	}
	return nil
}

func checkTokenIdentity(i Identity) error {
	if i.TokenFile.IsZero() {
		return errors.New("token_file is required")
	}
	u, err := url.Parse(i.APIURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return fmt.Errorf("api_url %q must be an http(s) URL with a host", i.APIURL)
	}
	if u.User != nil {
		return errors.New("api_url must not hold credentials; use token_file")
	}
	if i.githubSet() {
		return errors.New("app_id, private_key_file, installations, repos and slug are for GitHub kinds")
	}
	if i.Workspace != "" || len(i.Teams) > 0 || i.linearAppSet() {
		return errors.New("workspace, teams and client_* are for Linear kinds")
	}
	if i.azdoSet() {
		return errors.New("organization and projects are for kind azdo")
	}
	if i.AuthHeader != "" && (strings.TrimSpace(i.AuthHeader) == "" || strings.ContainsAny(i.AuthHeader, " \t\r\n:")) {
		return fmt.Errorf("auth_header %q is not a valid HTTP header name", i.AuthHeader)
	}
	if i.AuthScheme != "" && (strings.TrimSpace(i.AuthScheme) == "" || strings.ContainsAny(i.AuthScheme, "\r\n")) {
		return fmt.Errorf("auth_scheme %q must not be blank or contain line breaks", i.AuthScheme)
	}
	for _, g := range i.Targets {
		if g == "" {
			return errors.New("targets: empty pattern")
		}
		if _, err := path.Match(g, ""); err != nil {
			return fmt.Errorf("targets: bad glob %q", g)
		}
	}
	return nil
}

func checkAzDOIdentity(i Identity) error {
	if i.TokenFile.IsZero() {
		return errors.New("token_file is required")
	}
	if strings.TrimSpace(i.Organization) == "" && strings.TrimSpace(i.APIURL) == "" {
		return errors.New("organization or api_url is required")
	}
	if i.APIURL != "" {
		u, err := url.Parse(i.APIURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return fmt.Errorf("api_url %q must be an http(s) URL with a host", i.APIURL)
		}
		if u.User != nil {
			return errors.New("api_url must not hold credentials; use token_file")
		}
	}
	if len(i.Projects) == 0 {
		return errors.New("projects is required")
	}
	for _, p := range i.Projects {
		if strings.TrimSpace(p) == "" {
			return errors.New("projects: empty project pattern")
		}
		if _, err := path.Match(strings.ToLower(p), ""); err != nil {
			return fmt.Errorf("projects: bad glob %q", p)
		}
	}
	if i.AuthScheme != "" && !strings.EqualFold(i.AuthScheme, "basic") && !strings.EqualFold(i.AuthScheme, "bearer") {
		return fmt.Errorf("auth_scheme %q must be basic or bearer", i.AuthScheme)
	}
	if i.githubSet() {
		return errors.New("app_id, private_key_file, installations, repos and slug are for GitHub kinds")
	}
	if i.Workspace != "" || len(i.Teams) > 0 || i.linearAppSet() {
		return errors.New("workspace, teams and client_* are for Linear kinds")
	}
	if i.AuthHeader != "" || len(i.Targets) > 0 {
		return errors.New("auth_header and targets are for kind token")
	}
	return nil
}

func (i Identity) githubSet() bool {
	return i.AppID != 0 || !i.PrivateKeyFile.IsZero() || len(i.Installations) > 0 || len(i.Repos) > 0 || i.Slug != ""
}

func (i Identity) linearAppSet() bool {
	return !i.ClientIDFile.IsZero() || !i.ClientSecretFile.IsZero() || len(i.Scopes) > 0 || i.TokenURL != ""
}

func (i Identity) tokenOnlySet() bool {
	return i.AuthScheme != "" || i.AuthHeader != "" || len(i.Targets) > 0
}

func (i Identity) azdoSet() bool {
	return i.Organization != "" || len(i.Projects) > 0
}

// IdentityFor returns the first identity, in sorted name order, among
// names that covers target: an owner/repo for GitHub, a team key for
// Linear, an org/project or project for Azure DevOps, or a matching target
// pattern for token identities. No match is "", false.
func (c *Config) IdentityFor(names []string, target string) (string, bool) {
	names = slices.Clone(names)
	slices.Sort(names)
	for _, n := range names {
		i, ok := c.Identities[n]
		if !ok {
			continue
		}
		if i.CoversRepo(target) || i.CoversTeam(target) || i.CoversAzDOProject(target) || i.CoversTarget(target) {
			return n, true
		}
	}
	return "", false
}

// IdentityNames lists every configured identity, sorted.
func (c *Config) IdentityNames() []string { return slices.Sorted(maps.Keys(c.Identities)) }
