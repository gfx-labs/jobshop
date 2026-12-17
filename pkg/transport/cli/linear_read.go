package cli

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Linear read commands (#279). Each asks the controller for the team's
// token (identity.token), so team scoping is the same as issue|comment|state.

type linearContextCmd struct {
	Key         string `arg:"" help:"Issue key, e.g. ENG-123."`
	AllComments bool   `name:"all-comments" help:"Every comment (up to 250), not the 10 newest."`
}

type linearFilterFlags struct {
	linear.Filter `embed:""`
}

// withTeam fills in --team when it was left out: the host's one Linear
// team, asked of the controller (the CLI never reads the config). None or
// several is an error naming them, so the caller picks (JOB-201).
func (f linearFilterFlags) withTeam(g *Globals) (linear.Filter, error) {
	if strings.TrimSpace(f.Team) != "" {
		return f.Filter, nil
	}
	var r rpc.LinearTeamsResult
	if err := g.call(rpc.MethodLinearTeams, nil, &r); err != nil {
		return f.Filter, fmt.Errorf("--team not given and the host's teams are unknown: %w", err)
	}
	switch len(r.Teams) {
	case 1:
		f.Team = r.Teams[0]
		return f.Filter, nil
	case 0:
		return f.Filter, errors.New("--team is required: the host has no Linear team configured")
	}
	return f.Filter, fmt.Errorf("--team is required: the host has several Linear teams (%s)", strings.Join(r.Teams, ", "))
}

type linearListCmd struct {
	linearFilterFlags
}

type linearSearchCmd struct {
	Query string `arg:"" help:"Search text."`
	linearFilterFlags
}

type linearCatalogCmd struct {
	Kind string `arg:"" enum:"projects,labels,states,users" help:"projects, labels, states or users."`
	Team string `required:"" help:"Team key, e.g. ENG."`
}

type linearEligibleCmd struct {
	Key        string   `arg:"" help:"Issue key."`
	SkipLabels []string `name:"skip-labels" sep:"," help:"Labels that make an issue ineligible (comma-separated; the pack's linear_skip_labels)."`
}

func (c linearContextCmd) Run(g *Globals, l *linearCmd) error {
	return l.query(g, c.Key, func(ctx context.Context, cl *linear.Client) (any, error) {
		return cl.GetContext(ctx, c.Key, c.AllComments)
	})
}

// teamKey returns a key-shaped name for the team so client() can parse it.
func teamKey(team string) string { return strings.ToUpper(strings.TrimSpace(team)) + "-1" }

func (c linearListCmd) Run(g *Globals, l *linearCmd) error {
	f, err := c.withTeam(g)
	if err != nil {
		return err
	}
	return l.query(g, teamKey(f.Team), func(ctx context.Context, cl *linear.Client) (any, error) {
		return cl.List(ctx, f)
	})
}

func (c linearSearchCmd) Run(g *Globals, l *linearCmd) error {
	f, err := c.withTeam(g)
	if err != nil {
		return err
	}
	return l.query(g, teamKey(f.Team), func(ctx context.Context, cl *linear.Client) (any, error) {
		return cl.Search(ctx, c.Query, f)
	})
}

func (c linearCatalogCmd) Run(g *Globals, l *linearCmd) error {
	return l.query(g, teamKey(c.Team), func(ctx context.Context, cl *linear.Client) (any, error) {
		return cl.Catalog(ctx, strings.ToUpper(c.Team), c.Kind)
	})
}

// errNotEligible exits 1 after the JSON answer is printed.
var errNotEligible = errors.New("not eligible")

func (c linearEligibleCmd) Run(g *Globals, l *linearCmd) error {
	return l.withClient(g, c.Key, func(ctx context.Context, cl *linear.Client) error {
		is, err := cl.GetContext(ctx, c.Key, false)
		if err != nil {
			return err
		}
		var runs []domain.Ticket
		for _, st := range []string{domain.RunRunning, domain.RunNeedsHuman} {
			var rs []domain.Ticket
			if err := g.call(rpc.MethodRunList, rpc.RunListParams{State: st}, &rs); err != nil {
				return err
			}
			runs = append(runs, rs...)
		}
		e := linear.Eligible(is, c.SkipLabels, openLinearRun(runs, is.Identifier))
		if e.Eligible {
			// Stated GitHub dependencies (JOB-68) cost a gh call each, so
			// only check them when nothing else already blocks.
			owner, _, _ := strings.Cut(originRepo(), "/")
			if err := is.CheckDeps(ctx, owner, ghIssueOpen); err != nil {
				return err
			}
			e = linear.Eligible(is, c.SkipLabels, openLinearRun(runs, is.Identifier))
		}
		if err := printJSON(e); err != nil {
			return err
		}
		if !e.Eligible {
			return fmt.Errorf("%w: %s", errNotEligible, e.Reason)
		}
		return nil
	})
}

// ghIssueOpen reads a GitHub issue's state with gh.
func ghIssueOpen(ctx context.Context, d linear.GitHubDep) (bool, error) {
	gh, err := realGH()
	if err != nil {
		return false, err
	}
	out, err := exec.CommandContext(ctx, gh, "api", fmt.Sprintf("repos/%s/issues/%d", d.Repo, d.Number), "--jq", ".state").Output()
	if err != nil {
		return false, fmt.Errorf("gh api: %w", err)
	}
	return strings.TrimSpace(string(out)) == "open", nil
}

// openLinearRun is the id of an open run whose meta.linear.issue is key.
func openLinearRun(runs []domain.Ticket, key string) string {
	for _, r := range runs {
		if r.Status == domain.StatusClosed {
			continue
		}
		if issue := domain.MetaString(r.Meta, "linear", "issue"); issue != "" && strings.EqualFold(issue, key) {
			return r.ID
		}
	}
	return ""
}
