package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/azdo"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/outage"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// apiClients holds one client per identity, shared by every caller in the
// controller: its reads and writes, the pollers, activity, identity check
// and the built-ins. A client keeps no per-call state; a poller's request
// timeout and a callback's observer ride on the context.
type apiClients struct {
	mu     sync.Mutex
	linear map[string]*linear.Client
	azdo   map[string]*azdo.Client
	// github is keyed by identity and, for a github-app, the installation
	// owner: each installation has its own token.
	github map[string]*github.Client
	// host is the gh CLI's token, for repos no identity covers.
	host      *github.Client
	hostToken identity.HostToken
	azdoScan  azdoScanCache
}

// linearFor returns identity name's shared Linear client under cfg.
func (c *Controller) linearFor(cfg *config.Config, name string) *linear.Client {
	c.clients.mu.Lock()
	defer c.clients.mu.Unlock()
	// The identity's api_url wins; linearURL is the in-process tests' fake.
	url := c.linearURL
	if u := cfg.Identities[name].APIURL; u != "" {
		url = u
	}
	if cl, ok := c.clients.linear[name]; ok && cl.URL == linearBase(url) {
		return cl
	}
	if c.clients.linear == nil {
		c.clients.linear = map[string]*linear.Client{}
	}
	cl := linear.New(url, identitySource{c: c, name: name})
	c.clients.linear[name] = cl
	return cl
}

// linearForTeam is linearFor for the identity covering team under cfg.
func (c *Controller) linearForTeam(cfg *config.Config, team string) (*linear.Client, error) {
	name, ok := cfg.IdentityFor(cfg.IdentityNames(), team)
	if !ok {
		return nil, fmt.Errorf("no identity covers team %s", team)
	}
	return c.linearFor(cfg, name), nil
}

// linearClientIn returns the shared client of the identity covering key's team under cfg.
func (c *Controller) linearClientIn(cfg *config.Config, key string) (*linear.Client, error) {
	team, ok := linear.Team(key)
	if !ok {
		return nil, fmt.Errorf("bad Linear issue key %q", key)
	}
	return c.linearForTeam(cfg, team)
}

// azdoFor returns identity name's shared Azure DevOps Boards client under cfg.
func (c *Controller) azdoFor(cfg *config.Config, name string) *azdo.Client {
	id := cfg.Identities[name]
	base := id.AzDOBaseURL()
	scheme := id.AzDOAuthScheme()
	c.clients.mu.Lock()
	defer c.clients.mu.Unlock()
	if cl, ok := c.clients.azdo[name]; ok && cl.BaseURL == base && cl.AuthScheme == scheme {
		return cl
	}
	if c.clients.azdo == nil {
		c.clients.azdo = map[string]*azdo.Client{}
	}
	cl := azdo.New(base, identitySource{c: c, name: name}, scheme)
	c.clients.azdo[name] = cl
	return cl
}

// azdoForScope resolves the Azure DevOps identity covering scope ("org/project"
// or "project") and returns its shared client together with the project name.
func (c *Controller) azdoForScope(cfg *config.Config, scope string) (*azdo.Client, string, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return nil, "", errors.New("azdo: project scope is required")
	}
	name, ok := cfg.IdentityFor(cfg.IdentityNames(), scope)
	if !ok {
		return nil, "", fmt.Errorf("no Azure DevOps identity covers %q", scope)
	}
	id := cfg.Identities[name]
	if !config.IsAzDO(id.Kind) {
		return nil, "", fmt.Errorf("identity %s is kind %q, not azdo", name, id.Kind)
	}
	_, project := azdo.ParseScope(scope, id.Organization)
	if project == "" {
		return nil, "", fmt.Errorf("azdo: bad project scope %q", scope)
	}
	return c.azdoFor(cfg, name), project, nil
}

// githubFor returns identity name's shared GitHub client for repo: a
// github-app has one per installation owner, a github-token one in all.
func (c *Controller) githubFor(name string, id config.Identity, repo string) *github.Client {
	key, target := name, ""
	if id.Kind == config.IdentityGitHubApp {
		owner, _, _ := strings.Cut(repo, "/")
		key, target = name+"/"+owner, owner+"/"
	}
	c.clients.mu.Lock()
	defer c.clients.mu.Unlock()
	if cl, ok := c.clients.github[key]; ok && cl.Base == apiBase(id.APIURL) {
		return cl
	}
	if c.clients.github == nil {
		c.clients.github = map[string]*github.Client{}
	}
	cl := github.New(id.APIURL, identitySource{c: c, name: name, target: target})
	c.clients.github[key] = cl
	return cl
}

// githubForRepo is the client of the GitHub identity covering repo under
// cfg, or of identity name when set.
func (c *Controller) githubForRepo(cfg *config.Config, name, repo string) (*github.Client, error) {
	if name == "" {
		name, _ = cfg.IdentityFor(cfg.IdentityNames(), repo)
	}
	id, ok := cfg.Identities[name]
	if !ok || !config.IsGitHub(id.Kind) {
		return nil, fmt.Errorf("no GitHub identity covers %s", repo)
	}
	return c.githubFor(name, id, repo), nil
}

// githubOrHost is githubForRepo, else the host's gh token for a repo no
// identity covers (activity, subscriptions and decisions predate
// identities and still serve a host logged in with gh).
func (c *Controller) githubOrHost(cfg *config.Config, name, repo string) *github.Client {
	if cl, err := c.githubForRepo(cfg, name, repo); err == nil {
		return cl
	}
	c.clients.mu.Lock()
	defer c.clients.mu.Unlock()
	if c.clients.host == nil {
		c.clients.host = github.New("", &c.clients.hostToken)
	}
	return c.clients.host
}

// githubApp is a github-app identity's client authenticated as the App
// itself (its JWT), for the App endpoints such as hook deliveries.
func (c *Controller) githubApp(id config.Identity) *github.Client {
	return github.New(id.APIURL, appJWT{c: c, id: id})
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
	c  *Controller
	id config.Identity
}

func (a appJWT) Token(context.Context) (string, error) { return identity.JWTFor(a.id, a.c.now()) }

func (a appJWT) Renew(ctx context.Context, _ string) (string, error) { return a.Token(ctx) }

// identitySource is an identity's token from the minter, under the
// identity as currently configured, so a reload that rotates its key file
// or scopes applies to the next request.
type identitySource struct {
	c      *Controller
	name   string
	target string // owner/ of the installation a github-app mints for
}

func (src identitySource) identity() (config.Identity, error) {
	if src.c.minter == nil {
		return config.Identity{}, errors.New("no identity minter")
	}
	id, ok := src.c.config().Identities[src.name]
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
	t, err := src.c.minter.Token(ctx, src.name, id, src.target)
	if err != nil {
		src.c.noteIdentityError(ctx, src.name, err)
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
	t, err := src.c.minter.Renew(ctx, src.name, id, src.target, stale)
	if err != nil {
		src.c.noteIdentityError(ctx, src.name, err)
	}
	return t.Token, err
}

// identitiesFor lists the identities the caller may act as: all for the
// admin socket, else the session's project plus pool identities.
func (c *Controller) identitiesFor(cfg *config.Config, sc scope) []string {
	if sc.admin {
		return cfg.IdentityNames()
	}
	var out []string
	if p, ok := cfg.Projects[sc.project]; ok {
		out = append(out, p.Identities...)
	}
	if p, ok := cfg.Pools[sc.pool]; ok {
		out = append(out, p.Identities...)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// resolveIdentity picks the identity covering target. No match is a
// forbidden error naming the target, so an agent escalates instead of
// retrying.
func (c *Controller) resolveIdentity(cfg *config.Config, sc scope, target string) (string, config.Identity, error) {
	if target == "" {
		return "", config.Identity{}, fmt.Errorf("%w: identity: no target given", rpc.ErrForbidden)
	}
	names := c.identitiesFor(cfg, sc)
	name, ok := cfg.IdentityFor(names, target)
	if !ok {
		who := "this session"
		if sc.admin {
			who = "jobshop"
		}
		return "", config.Identity{}, fmt.Errorf("%w: no identity covers %s for %s (allowed: %v); add it to an identity's repos or teams and the project's identities", rpc.ErrForbidden, target, who, names)
	}
	return name, cfg.Identities[name], nil
}

// identityList describes identity coverage and grants without exposing credentials.
func (c *Controller) identityList(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "identity list"); err != nil {
		return nil, err
	}
	cfg := c.config()
	out := []rpc.IdentityInfo{}
	for _, n := range cfg.IdentityNames() {
		i := cfg.Identities[n]
		info := rpc.IdentityInfo{
			Name: n, Kind: i.Kind, AppID: i.AppID, Repos: i.Repos,
			Workspace: i.Workspace, Teams: i.Teams,
			Organization: i.Organization, AzDOProjects: i.Projects,
		}
		for o := range i.Installations {
			info.Owners = append(info.Owners, o)
		}
		sort.Strings(info.Owners)
		for pn, p := range cfg.Projects {
			if slices.Contains(p.Identities, n) {
				info.Projects = append(info.Projects, pn)
			}
		}
		sort.Strings(info.Projects)
		for pn, p := range cfg.Pools {
			if slices.Contains(p.Identities, n) {
				info.Pools = append(info.Pools, pn)
			}
		}
		sort.Strings(info.Pools)
		out = append(out, info)
	}
	return out, nil
}

// identityCheck verifies the host's credentials for an admin-supplied target.
func (c *Controller) identityCheck(ctx context.Context, sc scope, p rpc.IdentityParams) (any, error) {
	if err := requireAdmin(sc, "identity check"); err != nil {
		return nil, err
	}
	cfg := c.config()
	name, id, err := c.resolveIdentity(cfg, scope{admin: true}, p.Target)
	if err != nil {
		return nil, err
	}
	t, err := c.minter.Token(ctx, name, id, p.Target)
	if err != nil {
		c.noteIdentityError(ctx, name, err)
		return nil, err
	}
	res := rpc.IdentityCheckResult{Target: p.Target, Identity: name, Kind: id.Kind, Expires: t.Expires}
	if config.IsLinear(id.Kind) {
		// A minted token can still be refused by the API; reading viewer
		// proves it works (#278).
		v, err := c.linearFor(cfg, name).Viewer(ctx)
		if err != nil {
			return nil, fmt.Errorf("identity %s: %w", name, err)
		}
		res.Viewer = v.Name
	}
	if config.IsAzDO(id.Kind) {
		v, err := c.azdoFor(cfg, name).Viewer(ctx)
		if err != nil {
			return nil, fmt.Errorf("identity %s: %w", name, err)
		}
		res.Viewer = v.DisplayName
	}
	if id.Kind == config.IdentityGitHubToken {
		l, err := c.minter.Login(ctx, name, id)
		if err != nil {
			return nil, err
		}
		res.Viewer = l
	}
	return res, nil
}

// identityToken resolves the target within the caller's grants before minting.
func (c *Controller) identityToken(ctx context.Context, sc scope, p rpc.IdentityParams) (any, error) {
	cfg := c.config()
	name, id, err := c.resolveIdentity(cfg, sc, p.Target)
	if err != nil {
		return nil, err
	}
	var t identity.Token
	renewed := false
	if p.Stale != "" && config.IsLinear(id.Kind) {
		t, err = c.minter.Renew(ctx, name, id, p.Target, p.Stale)
		renewed = err == nil
	} else {
		t, err = c.minter.Token(ctx, name, id, p.Target)
	}
	if err != nil {
		c.noteIdentityError(ctx, name, err)
		return nil, fmt.Errorf("identity token for %s: %w", p.Target, err)
	}
	if renewed {
		c.log.WarnContext(ctx, "linear token refused for a session, renewed", "identity", name, "target", p.Target, "actor", sc.actor)
	}
	c.log.InfoContext(ctx, "identity token", "identity", name, "target", p.Target, "actor", sc.actor)
	res := rpc.IdentityTokenResult{Identity: name, Kind: id.Kind, Token: t.Token, Expires: t.Expires}
	if config.IsAzDO(id.Kind) {
		res.APIURL = id.AzDOBaseURL()
		res.AuthScheme = id.AzDOAuthScheme()
	} else if id.Kind == config.IdentityToken {
		res.APIURL = id.APIURL
		res.AuthScheme = id.TokenAuthScheme()
	}
	return res, nil
}

const (
	// outageProbeTimeout bounds one probe: a mint plus one GET.
	outageProbeTimeout = 45 * time.Second
	outageProbe        = time.Minute
)

// outageProbeKey is the off-pass call key of an identity's probe.
func outageProbeKey(name string) string { return "outage\x00" + name }

// noteIdentityError pauses the pools of identity name when err says the
// host cannot get credentials. Other errors (a refused target, a bad
// request) are the caller's and change nothing.
func (c *Controller) noteIdentityError(ctx context.Context, name string, err error) {
	if !identity.Outage(err) {
		return
	}
	pools := outage.Pools(c.config(), name)
	if len(pools) == 0 {
		return
	}
	line := outage.Line(err)
	if c.outages.Record(name, line, pools, c.now(), outageProbe) {
		c.log.WarnContext(ctx, "host outage: pools paused", "identity", name, "pools", pools, "err", line)
	}
}

// releaseForOutage hands the step held under cl back to its pool now,
// counting no attempt, and says why on the ticket. how names what the
// agent did (closed failed, released).
func (c *Controller) releaseForOutage(ctx context.Context, cfg *config.Config, actor string, cl store.Claim, how, why string) (domain.Ticket, error) {
	t, err := c.store.Release(ctx, actor, cl.TicketID, &cl, store.Outcome{Reason: "host outage: " + why, Until: c.now()})
	if err != nil {
		return t, err
	}
	note := fmt.Sprintf("Step %s during a host outage (%s): handed back without counting a failed attempt. The pool starts no claims until credentials work again.", how, why)
	if _, err := store.AddComment(ctx, c.store, "controller", t.ID, note); err != nil {
		c.log.WarnContext(ctx, "outage comment", "ticket", t.ID, "err", err)
	}
	c.stepEvent(ctx, cfg, t)
	return t, nil
}

// probeOutages applies finished probes and starts the due ones off the
// pass. A successful probe lifts the pause; a failed one waits another
// outageProbe.
func (c *Controller) probeOutages(ctx context.Context, cfg *config.Config) {
	for _, name := range c.outages.Due(c.now()) {
		key := outageProbeKey(name)
		calls := c.offCalls()
		if v, ok := calls.Take(key); ok {
			err, _ := v.(error)
			c.probed(ctx, name, err)
			continue
		}
		calls.Go(key, "outage", outageProbeTimeout, true, func(ctx context.Context) any {
			if err := c.probeIdentity(ctx, cfg, name); err != nil {
				return err
			}
			return nil
		})
	}
}

func (c *Controller) probed(ctx context.Context, name string, err error) {
	o, ok := c.outages.Complete(name, err, c.now(), outageProbe)
	if !ok {
		return
	}
	if err != nil {
		c.log.InfoContext(ctx, "host outage: probe failed", "identity", name, "err", o.Last)
		return
	}
	c.log.InfoContext(ctx, "host outage over: pools resume", "identity", name, "pools", o.Pools, "paused_for", c.now().Sub(o.Since))
}

// probeIdentity mints a fresh token for identity name and uses it: GET
// /rate_limit for GitHub, the viewer for Linear.
func (c *Controller) probeIdentity(ctx context.Context, cfg *config.Config, name string) error {
	id, ok := cfg.Identities[name]
	if !ok {
		return nil // a reload removed it: nothing left to wait for
	}
	target := ""
	if id.Kind == config.IdentityGitHubApp {
		if owners := slices.Sorted(maps.Keys(id.Installations)); len(owners) > 0 {
			target = owners[0] + "/probe"
		}
	}
	if err := c.minter.Probe(ctx, name, id, target); err != nil {
		return err
	}
	if config.IsLinear(id.Kind) {
		if _, err := c.linearFor(cfg, name).Viewer(ctx); err != nil {
			return err
		}
	}
	if config.IsAzDO(id.Kind) {
		if _, err := c.azdoFor(cfg, name).Viewer(ctx); err != nil {
			return err
		}
	}
	return nil
}

type activityHost struct{ c *Controller }

func (h activityHost) Config() *config.Config                 { return h.c.config() }
func (h activityHost) Now() time.Time                         { return h.c.now() }
func (h activityHost) Log() *slog.Logger                      { return h.c.log }
func (h activityHost) Store() store.Store                     { return h.c.store }
func (h activityHost) After(d time.Duration) <-chan time.Time { return h.c.after(d) }
func (h activityHost) Inbox(ctx context.Context, items []rpc.ActivityItem) {
	h.c.inboxActivity(ctx, items)
}
func (h activityHost) Ingest(ctx context.Context) { h.c.ingestPass(ctx) }

// Admitted checks newly admitted merges for reverts before the cache is saved.
func (h activityHost) Admitted(ctx context.Context, items []rpc.ActivityItem) {
	if rs, ok := h.c.activitySource().(github.PullSource); ok {
		h.c.checkReverts(ctx, rs, items)
	}
}

func (h activityHost) Changed(now time.Time) {
	if h.c.events != nil {
		h.c.events.Publish([]rpc.Event{{Kind: rpc.EventKindActivity, Time: now}})
	}
}

type activityClients struct{ c *Controller }

func (a activityClients) Config() *config.Config { return a.c.config() }
func (a activityClients) Now() time.Time         { return a.c.now() }

func (a activityClients) Linear(team string) (*linear.Client, error) {
	return a.c.linearForTeam(a.c.config(), team)
}

func (a activityClients) GitHub(repo string) *github.Client {
	return a.c.githubOrHost(a.c.config(), "", repo)
}

func (a activityClients) GitHubSelf(ctx context.Context, repo string) string {
	return a.c.threadEngine().Self(ctx, repo)
}

// activitySource is the configured activity source: the test fake, else
// the live APIs.
func (c *Controller) activitySource() activity.Source {
	if c.activitySrc != nil {
		return c.activitySrc
	}
	return &activity.Live{C: activityClients{c}}
}

// Build links at read time so ticket and workflow edits are visible immediately.
func (c *Controller) activityLinks(ctx context.Context) (map[string][]string, error) {
	all, err := c.store.List(ctx, store.Filter{Limit: math.MaxInt32})
	if err != nil {
		return nil, err
	}
	return activity.Links(all, c.config()), nil
}

// activityList lists configured sources even before the first poll.
func (c *Controller) activityList(ctx context.Context, sc scope, p rpc.ActivityListParams) (any, error) {
	if err := c.requireGrant(sc, "activity", "activity list"); err != nil {
		return nil, err
	}
	if !activity.ValidBots(p.Bots) {
		return nil, fmt.Errorf("%w: bots must be humans, bots or all", domain.ErrInvalid)
	}
	cfg := c.config()
	res := rpc.ActivityListResult{Items: []rpc.ActivityItem{}, Sources: []string{}}
	for _, r := range cfg.ActivityRepos() {
		res.Sources = append(res.Sources, rpc.ActivityGitHub+":"+r)
	}
	for _, t := range cfg.ActivityTeams() {
		res.Sources = append(res.Sources, rpc.ActivityLinear+":"+t)
	}
	if cfg.Activity == nil {
		return res, nil
	}
	if !c.activitySvc().Loaded() {
		return res, nil // nothing polled yet
	}
	links, err := c.activityLinks(ctx)
	if err != nil {
		return nil, err
	}
	res.Items = c.activitySvc().List(p, links, c.now())
	return res, nil
}

// ghCallSeq makes activity ids unique within one controller run.
var ghCallSeq atomic.Int64

// recordRedacted names the affected write, never its content.
func (c *Controller) recordRedacted(actor, what, target string) {
	now := c.now()
	c.activitySvc().Record(rpc.ActivityItem{
		ID:     fmt.Sprintf("redact:%s:%d:%d", actor, now.UnixNano(), ghCallSeq.Add(1)),
		Source: "jobshop", Kind: "redact", Actor: actor, Bot: true, At: now,
		Title: strings.TrimSpace(fmt.Sprintf("secrets masked in %s %s", what, target)), Redacted: true,
	})
}

// activityRecord adds one `jobshop gh` mutating call to the activity
// feed (#349), allowed or not, so Desk shows what agents did and tried.
// Any session may record its own calls; the actor is the caller.
func (c *Controller) activityRecord(_ context.Context, sc scope, p rpc.ActivityRecordParams) (any, error) {
	if p.Action == "" || p.Decision == "" {
		return nil, fmt.Errorf("%w: action and decision are required", domain.ErrInvalid)
	}
	actor := sc.session
	if actor == "" {
		actor = sc.actor
	}
	if c.config().Activity == nil {
		return struct{}{}, nil // no feed configured: nothing to record into
	}
	now := c.now()
	_, ref, _ := strings.Cut(p.Target, "#")
	title := fmt.Sprintf("gh %s %s (%s, exit %d)", p.Action, p.Target, p.Decision, p.ExitCode)
	c.activitySvc().Record(rpc.ActivityItem{
		ID:     fmt.Sprintf("gh-call:%s:%d:%d", actor, now.UnixNano(), ghCallSeq.Add(1)),
		Source: rpc.ActivityGitHub, Repo: p.Repo, Kind: "gh-" + p.Action,
		Actor: actor, Bot: true, At: now, Title: strings.TrimSpace(title),
		Body: activity.Truncate(p.Command), Ref: ref,
	})
	return struct{}{}, nil
}
