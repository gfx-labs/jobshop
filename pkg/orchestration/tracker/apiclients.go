package tracker

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// apiClients holds one client per identity, shared by every caller in the
// controller: its reads and writes, the pollers, activity, identity check
// and the built-ins. A client keeps no per-call state; a poller's request
// timeout and a callback's observer ride on the context.
type apiClients struct {
	mu     sync.Mutex
	linear map[string]*linear.Client
	// github is keyed by identity and, for a github-app, the installation
	// owner: each installation has its own token.
	github map[string]*github.Client
	// host is the gh CLI's token, for repos no identity covers.
	host *github.Client
}

// LinearFor returns identity name's shared Linear client under cfg.
func (s *Service) LinearFor(cfg *config.Config, name string) *linear.Client {
	s.clients.mu.Lock()
	defer s.clients.mu.Unlock()
	// The identity's api_url wins; linearURL is the in-process tests' fake.
	url := s.d.LinearURL()
	if u := cfg.Identities[name].APIURL; u != "" {
		url = u
	}
	if cl, ok := s.clients.linear[name]; ok && cl.URL == linearBase(url) {
		return cl
	}
	if s.clients.linear == nil {
		s.clients.linear = map[string]*linear.Client{}
	}
	cl := linear.New(url, identitySource{s: s, name: name})
	s.clients.linear[name] = cl
	return cl
}

// LinearForTeam is LinearFor for the identity covering team under cfg.
func (s *Service) LinearForTeam(cfg *config.Config, team string) (*linear.Client, error) {
	name, ok := cfg.IdentityFor(cfg.IdentityNames(), team)
	if !ok {
		return nil, fmt.Errorf("no identity covers team %s", team)
	}
	return s.LinearFor(cfg, name), nil
}

// GitHubFor returns identity name's shared GitHub client for repo: a
// github-app has one per installation owner, a github-token one in all.
func (s *Service) GitHubFor(name string, id config.Identity, repo string) *github.Client {
	key, target := name, ""
	if id.Kind == config.IdentityGitHubApp {
		owner, _, _ := strings.Cut(repo, "/")
		key, target = name+"/"+owner, owner+"/"
	}
	s.clients.mu.Lock()
	defer s.clients.mu.Unlock()
	if cl, ok := s.clients.github[key]; ok && cl.Base == apiBase(id.APIURL) {
		return cl
	}
	if s.clients.github == nil {
		s.clients.github = map[string]*github.Client{}
	}
	cl := github.New(id.APIURL, identitySource{s: s, name: name, target: target})
	s.clients.github[key] = cl
	return cl
}

// GitHubForRepo is the client of the GitHub identity covering repo under
// cfg, or of identity name when set.
func (s *Service) GitHubForRepo(cfg *config.Config, name, repo string) (*github.Client, error) {
	if name == "" {
		name, _ = cfg.IdentityFor(cfg.IdentityNames(), repo)
	}
	id, ok := cfg.Identities[name]
	if !ok || !config.IsGitHub(id.Kind) {
		return nil, fmt.Errorf("no GitHub identity covers %s", repo)
	}
	return s.GitHubFor(name, id, repo), nil
}

// GitHubOrHost is GitHubForRepo, else the host's gh token for a repo no
// identity covers (activity, subscriptions and decisions predate
// identities and still serve a host logged in with gh).
func (s *Service) GitHubOrHost(cfg *config.Config, name, repo string) *github.Client {
	if cl, err := s.GitHubForRepo(cfg, name, repo); err == nil {
		return cl
	}
	s.clients.mu.Lock()
	defer s.clients.mu.Unlock()
	if s.clients.host == nil {
		s.clients.host = github.New("", s.d.HostToken)
	}
	return s.clients.host
}

// GitHubApp is a github-app identity's client authenticated as the App
// itself (its JWT), for the App endpoints such as hook deliveries.
func (s *Service) GitHubApp(id config.Identity) *github.Client {
	return github.New(id.APIURL, appJWT{s: s, id: id})
}

func apiBase(u string) string {
	if u == "" {
		return github.DefaultAPIURL
	}
	return strings.TrimRight(u, "/")
}

func linearBase(u string) string {
	if u == "" {
		return linear.DefaultAPIURL
	}
	return u
}

// appJWT is a fresh App JWT per request; it lives ten minutes.
type appJWT struct {
	s  *Service
	id config.Identity
}

func (a appJWT) Token(context.Context) (string, error) { return a.s.d.JWT(a.id, a.s.d.Now()) }

func (a appJWT) Renew(ctx context.Context, _ string) (string, error) { return a.Token(ctx) }

// identitySource is an identity's token from the minter, under the
// identity as currently configured, so a reload that rotates its key file
// or scopes applies to the next request.
type identitySource struct {
	s      *Service
	name   string
	target string // owner/ of the installation a github-app mints for
}

func (src identitySource) identity() (config.Identity, error) {
	if !src.s.d.Credentials.CanMint() {
		return config.Identity{}, errors.New("no identity minter")
	}
	id, ok := src.s.d.Config().Identities[src.name]
	if !ok {
		return config.Identity{}, fmt.Errorf("identity %s is not configured", src.name)
	}
	return id, nil
}

func (src identitySource) Token(ctx context.Context) (string, error) {
	id, err := src.identity()
	if err != nil {
		return "", err
	}
	t, err := src.s.d.Credentials.Token(ctx, src.name, id, src.target)
	if err != nil {
		src.s.noteIdentityError(ctx, src.name, err)
	}
	return t.Token, err
}

// Renew mints past a refused token once, however many callers saw it
// refused (#866).
func (src identitySource) Renew(ctx context.Context, stale string) (string, error) {
	id, err := src.identity()
	if err != nil {
		return "", err
	}
	t, err := src.s.d.Credentials.Renew(ctx, src.name, id, src.target, stale)
	if err != nil {
		src.s.noteIdentityError(ctx, src.name, err)
	}
	return t.Token, err
}
