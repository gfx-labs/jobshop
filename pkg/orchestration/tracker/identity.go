package tracker

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Caller scopes session credentials to its project and pool.
type Caller struct {
	Admin                bool
	Actor, Project, Pool string
}

// identitiesFor lists the identities the caller may act as: all for the
// admin socket, else the session's project plus pool identities.
func (s *Service) identitiesFor(cfg *config.Config, sc Caller) []string {
	if sc.Admin {
		return cfg.IdentityNames()
	}
	var out []string
	if p, ok := cfg.Projects[sc.Project]; ok {
		out = append(out, p.Identities...)
	}
	if p, ok := cfg.Pools[sc.Pool]; ok {
		out = append(out, p.Identities...)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// resolveIdentity picks the identity covering target. No match is a
// forbidden error naming the target, so an agent escalates instead of
// retrying.
func (s *Service) resolveIdentity(cfg *config.Config, sc Caller, target string) (string, config.Identity, error) {
	if target == "" {
		return "", config.Identity{}, fmt.Errorf("%w: identity: no target given", rpc.ErrForbidden)
	}
	names := s.identitiesFor(cfg, sc)
	name, ok := cfg.IdentityFor(names, target)
	if !ok {
		who := "this session"
		if sc.Admin {
			who = "jobshop"
		}
		return "", config.Identity{}, fmt.Errorf("%w: no identity covers %s for %s (allowed: %v); add it to an identity's repos or teams and the project's identities", rpc.ErrForbidden, target, who, names)
	}
	return name, cfg.Identities[name], nil
}

// IdentityList describes identity coverage and grants without exposing credentials.
func (s *Service) IdentityList() []rpc.IdentityInfo {
	cfg := s.d.Config()
	out := []rpc.IdentityInfo{}
	for _, n := range cfg.IdentityNames() {
		i := cfg.Identities[n]
		info := rpc.IdentityInfo{Name: n, Kind: i.Kind, AppID: i.AppID, Repos: i.Repos, Workspace: i.Workspace, Teams: i.Teams}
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
	return out
}

// IdentityCheck verifies the host's credentials for an admin-supplied target.
func (s *Service) IdentityCheck(ctx context.Context, p rpc.IdentityParams) (any, error) {
	cfg := s.d.Config()
	name, id, err := s.resolveIdentity(cfg, Caller{Admin: true}, p.Target)
	if err != nil {
		return nil, err
	}
	t, err := s.d.Credentials.Token(ctx, name, id, p.Target)
	if err != nil {
		s.noteIdentityError(ctx, name, err)
		return nil, err
	}
	res := rpc.IdentityCheckResult{Target: p.Target, Identity: name, Kind: id.Kind, Expires: t.Expires}
	if config.IsLinear(id.Kind) {
		// A minted token can still be refused by the API; reading viewer
		// proves it works (#278).
		v, err := s.LinearFor(cfg, name).Viewer(ctx)
		if err != nil {
			return nil, fmt.Errorf("identity %s: %w", name, err)
		}
		res.Viewer = v.Name
	}
	if id.Kind == config.IdentityGitHubToken {
		l, err := s.d.Credentials.Login(ctx, name, id)
		if err != nil {
			return nil, err
		}
		res.Viewer = l
	}
	return res, nil
}

// IdentityToken resolves the target within the caller's grants before minting.
func (s *Service) IdentityToken(ctx context.Context, sc Caller, p rpc.IdentityParams) (any, error) {
	cfg := s.d.Config()
	name, id, err := s.resolveIdentity(cfg, sc, p.Target)
	if err != nil {
		return nil, err
	}
	var t rpc.IdentityTokenResult
	renewed := false
	if p.Stale != "" && config.IsLinear(id.Kind) {
		t, err = s.d.Credentials.Renew(ctx, name, id, p.Target, p.Stale)
		renewed = err == nil
	} else {
		t, err = s.d.Credentials.Token(ctx, name, id, p.Target)
	}
	if err != nil {
		s.noteIdentityError(ctx, name, err)
		return nil, fmt.Errorf("identity token for %s: %w", p.Target, err)
	}
	if renewed {
		s.d.Log().WarnContext(ctx, "linear token refused for a session, renewed", "identity", name, "target", p.Target, "actor", sc.Actor)
	}
	s.d.Log().InfoContext(ctx, "identity token", "identity", name, "target", p.Target, "actor", sc.Actor)
	return rpc.IdentityTokenResult{Identity: name, Kind: id.Kind, Token: t.Token, Expires: t.Expires}, nil
}
