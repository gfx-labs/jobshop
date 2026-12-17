package cli

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// linearCmd reads and updates Linear issues as the identity that covers
// the issue's team (#201). The key never leaves the controller except as
// the token for this call.
type linearCmd struct {
	APIURL string `name:"api-url" hidden:"" env:"JOBSHOP_LINEAR_URL" help:"Linear GraphQL endpoint (tests)."`
	// AllowSecretFindings skips the outbound secret check (#574); admin only.
	AllowSecretFindings bool              `name:"allow-secret-findings" help:"Send writes that hold a secret finding (admin callers only)."`
	Issue               linearIssueCmd    `cmd:"" aliases:"show" help:"Print a Linear issue with its comments as JSON."`
	Comment             linearCommentCmd  `cmd:"" help:"Comment on a Linear issue (e.g. the PR link)."`
	State               linearStateCmd    `cmd:"" help:"Move a Linear issue to a state of its team by name (e.g. Done on merge)."`
	Context             linearContextCmd  `cmd:"" help:"Print an issue with labels, blockers, relations, children, assignee, state and recent comments as JSON."`
	List                linearListCmd     `cmd:"" help:"List a team's issues as JSON, one page at a time."`
	Search              linearSearchCmd   `cmd:"" help:"Search a team's issues as JSON, one page at a time."`
	Catalog             linearCatalogCmd  `cmd:"" help:"List a team's projects, labels, states or users as JSON."`
	Eligible            linearEligibleCmd `cmd:"" help:"Intake gate: print whether an issue may start a run and why not. Exits 1 when not eligible."`
	Create              linearCreateCmd   `cmd:"" help:"Create an issue. --key makes a retry return the first result. Without --state it lands in the team's default state (often Backlog), which Linear intake skips unless it is in linear_intake_states (default Todo)."`
	Update              linearUpdateCmd   `cmd:"" help:"Change title, state, assignee or labels; reads the issue back to verify."`
	Assign              linearAssignCmd   `cmd:"" help:"Take an issue: assign it to a user, or to yourself with me. linear assign <KEY> me."`
	Label               linearLabelCmd    `cmd:"" help:"Add or remove labels: linear label <KEY> add|remove <label>... (same as update --add-label/--remove-label)."`
	Ask                 linearAskCmd      `cmd:"" help:"Comment a question, mentioning users so they are notified."`
	Relate              linearRelateCmd   `cmd:"" help:"Mark an issue as blocking or related to another."`
	API                 linearAPICmd      `cmd:"" name:"api" help:"Raw GraphQL call: LINEAR_API_KEY if set, else the team's identity. Mutations ask the guard (linear-api-mutation)."`
}

type linearIssueCmd struct {
	Key string `arg:"" help:"Issue key, e.g. ENG-123."`
}

type linearCommentCmd struct {
	Key  string `arg:"" help:"Issue key."`
	Body string `arg:"" help:"Comment text. Use - to read stdin."`
}

type linearStateCmd struct {
	Key   string `arg:"" help:"Issue key."`
	State string `arg:"" help:"State name, e.g. \"In Review\" or Done."`
}

func (l *linearCmd) client(g *Globals, key string) (*linear.Client, context.Context, context.CancelFunc, error) {
	team, ok := linear.Team(key)
	if !ok {
		return nil, nil, nil, fmt.Errorf("%q is not a Linear issue key like ENG-123", key)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	return linear.New(l.APIURL, &controllerToken{g: g, team: team}), ctx, cancel, nil
}

// controllerToken is the token of the identity covering team, asked of the
// controller once per command. When Linear refuses it, Renew names the
// refused token so the controller mints past it (#866): its cache can hold
// a token that another mint for the same Linear app revoked.
type controllerToken struct {
	g    *Globals
	team string
	tok  string
}

func (t *controllerToken) Token(ctx context.Context) (string, error) {
	if t.tok != "" {
		return t.tok, nil
	}
	return t.Renew(ctx, "")
}

func (t *controllerToken) Renew(_ context.Context, stale string) (string, error) {
	var r rpc.IdentityTokenResult
	if err := t.g.call(rpc.MethodIdentityToken, rpc.IdentityParams{Target: t.team, Stale: stale}, &r); err != nil {
		return "", fmt.Errorf("identity for %s: %w", t.team, err)
	}
	t.tok = r.Token
	return r.Token, nil
}

func (l *linearCmd) withClient(g *Globals, key string, fn func(context.Context, *linear.Client) error) error {
	cl, ctx, cancel, err := l.client(g, key)
	if err != nil {
		return err
	}
	defer cancel()
	return fn(ctx, cl)
}

func (l *linearCmd) query(g *Globals, key string, fn func(context.Context, *linear.Client) (any, error)) error {
	return l.withClient(g, key, func(ctx context.Context, cl *linear.Client) error {
		out, err := fn(ctx, cl)
		if err != nil {
			return err
		}
		return printJSON(out)
	})
}

func (c linearIssueCmd) Run(g *Globals, l *linearCmd) error {
	return l.query(g, c.Key, func(ctx context.Context, cl *linear.Client) (any, error) {
		return cl.GetIssue(ctx, c.Key)
	})
}

func (c linearCommentCmd) Run(g *Globals, l *linearCmd) error {
	body := c.Body
	if body == "-" {
		b, err := readInputFile("-", os.Stdin)
		if err != nil {
			return err
		}
		body = string(b)
	}
	if strings.TrimSpace(body) == "" {
		return fmt.Errorf("empty comment")
	}
	if err := checkOut(g, "linear comment", l.AllowSecretFindings, outText{"body", body}); err != nil {
		return err
	}
	return l.withClient(g, c.Key, func(ctx context.Context, cl *linear.Client) error {
		return cl.AddComment(ctx, c.Key, body)
	})
}

func (c linearStateCmd) Run(g *Globals, l *linearCmd) error {
	return l.withClient(g, c.Key, func(ctx context.Context, cl *linear.Client) error {
		st, err := cl.SetState(ctx, c.Key, c.State)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintf(stdout, "%s: %s\n", c.Key, st.Name)
		return err
	})
}
