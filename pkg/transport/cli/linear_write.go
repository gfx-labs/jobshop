package cli

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Linear write commands (#280). Each takes --key: the controller stores
// key -> result, so a retry after an unknown outcome prints the stored
// record instead of posting twice. Created entities get an id derived
// from the key, so a retry whose first attempt never reported back finds
// what it created. --dry-run prints the mutation and sends nothing.

type linearWriteFlags struct {
	Key    string `help:"Idempotency key: a repeat with the same key returns the first result instead of writing again."`
	DryRun bool   `name:"dry-run" help:"Print the mutation and send nothing."`
}

// id is the entity id for a keyed create, empty without a key.
func (f linearWriteFlags) id() string {
	if f.Key == "" {
		return ""
	}
	return linear.KeyID(f.Key)
}

func (f linearWriteFlags) mutate(g *Globals, l *linearCmd, key string, plan func(context.Context, *linear.Client) (linear.Mutation, error)) error {
	return l.withClient(g, key, func(ctx context.Context, cl *linear.Client) error {
		m, err := plan(ctx, cl)
		if err != nil {
			return err
		}
		out, err := f.do(ctx, g, cl, m)
		if err != nil {
			return err
		}
		return printJSON(out)
	})
}

// do sends m under the key; out is a linear.Result, or m on --dry-run.
func (f linearWriteFlags) do(ctx context.Context, g *Globals, cl *linear.Client, m linear.Mutation) (any, error) {
	var ks linear.KeyStore
	if f.Key != "" {
		ks = rpcKeys{g}
	}
	return cl.Do(ctx, ks, f.Key, f.DryRun, m)
}

// rpcKeys stores idempotency keys on the controller.
type rpcKeys struct{ g *Globals }

func (k rpcKeys) Claim(_ context.Context, key, op string) (string, bool, bool, error) {
	var w store.WriteKey
	if err := k.g.call(rpc.MethodWriteKeyClaim, rpc.WriteKeyParams{Key: key, Op: op}, &w); err != nil {
		return "", false, false, err
	}
	return w.Result, w.Done, !w.Done && !w.New, nil
}

func (k rpcKeys) Finish(_ context.Context, key, result string) (string, error) {
	var w store.WriteKey
	if err := k.g.call(rpc.MethodWriteKeyFinish, rpc.WriteKeyParams{Key: key, Result: result}, &w); err != nil {
		return "", err
	}
	return w.Result, nil
}

type linearCreateCmd struct {
	linear.CreateParams `embed:""`
	linearWriteFlags
}

func (c linearCreateCmd) Run(g *Globals, l *linearCmd) error {
	p := c.CreateParams
	if p.Description == "-" {
		b, err := readBody("-")
		if err != nil {
			return err
		}
		p.Description = b
	}
	if err := checkOut(g, "linear create", l.AllowSecretFindings, outText{"title", p.Title}, outText{"description", p.Description}); err != nil {
		return err
	}
	return l.withClient(g, teamKey(p.Team), func(ctx context.Context, cl *linear.Client) error {
		m, err := cl.PlanCreate(ctx, p, c.id())
		if err != nil {
			return err
		}
		out, err := c.do(ctx, g, cl, m)
		if err != nil {
			return err
		}
		if err := printJSON(out); err != nil {
			return err
		}
		if res, ok := out.(linear.Result); ok && p.State == "" && !res.Replayed {
			intakeNote(g, p.Team, res)
		}
		return nil
	})
}

// intakeNote warns on stderr when an issue created without --state landed
// outside the states Linear intake takes for its team (JOB-121): it sits
// there with no run until someone moves it. Quiet when no signal watches
// the team, when one takes any state, when the result is a replay (the
// first call noted it), or when the controller cannot say.
func intakeNote(g *Globals, team string, res linear.Result) {
	var in rpc.LinearIntakeResult
	if err := g.call(rpc.MethodLinearIntake, rpc.LinearIntakeParams{Team: team}, &in); err != nil || !in.Watched || len(in.States) == 0 {
		return
	}
	if res.State != "" && slices.ContainsFunc(in.States, func(s string) bool { return strings.EqualFold(s, res.State) }) {
		return
	}
	state := "the team's default state"
	if res.State != "" {
		state = res.State
	}
	key := res.Identifier
	if key == "" {
		key = "the issue"
	}
	warn(stderr, fmt.Sprintf("note: %s is in %s; Linear intake only takes %s (linear_intake_states), so no run starts until it moves there (jobshop linear state %s %q)",
		key, state, strings.Join(in.States, ", "), key, in.States[0]))
}

type linearUpdateCmd struct {
	IssueKey            string `arg:"" name:"issue" help:"Issue key."`
	linear.UpdateParams `embed:""`
	linearWriteFlags
}

func (c linearUpdateCmd) Run(g *Globals, l *linearCmd) error {
	if err := checkOut(g, "linear update", l.AllowSecretFindings, outText{"title", c.Title}); err != nil {
		return err
	}
	return c.mutate(g, l, c.IssueKey, func(ctx context.Context, cl *linear.Client) (linear.Mutation, error) {
		return cl.PlanUpdate(ctx, c.IssueKey, c.UpdateParams)
	})
}

type linearAskCmd struct {
	IssueKey         string `arg:"" name:"issue" help:"Issue key."`
	linear.AskParams `embed:""`
	linearWriteFlags
}

func (c linearAskCmd) Run(g *Globals, l *linearCmd) error {
	body, err := readBody(c.Body)
	if err != nil {
		return err
	}
	if err := checkOut(g, "linear ask", l.AllowSecretFindings, outText{"body", body}); err != nil {
		return err
	}
	p := c.AskParams
	p.Body = body
	return c.mutate(g, l, c.IssueKey, func(ctx context.Context, cl *linear.Client) (linear.Mutation, error) {
		return cl.PlanAsk(ctx, c.IssueKey, p, c.id())
	})
}

// linearLabelCmd adds or removes labels (JOB-9), like `jobshop label add`
// for tickets: `update --add-label/--remove-label` under the name agents
// look for. An unknown label fails with the team's label names.
type linearLabelCmd struct {
	IssueKey string   `arg:"" name:"issue" help:"Issue key."`
	Op       string   `arg:"" enum:"add,remove" help:"add or remove."`
	Labels   []string `arg:"" name:"label" help:"Label names."`
	linearWriteFlags
}

func (c linearLabelCmd) Run(g *Globals, l *linearCmd) error {
	u := linearUpdateCmd{IssueKey: c.IssueKey, linearWriteFlags: c.linearWriteFlags}
	if c.Op == "add" {
		u.AddLabels = c.Labels
	} else {
		u.RemoveLabels = c.Labels
	}
	return u.Run(g, l)
}

// linearAssignCmd is update --assignee under the name agents look for.
type linearAssignCmd struct {
	IssueKey string `arg:"" name:"issue" help:"Issue key."`
	User     string `arg:"" name:"user" help:"me, or a team member's name, display name or email."`
	State    string `help:"Also move the issue to this state (e.g. In Progress)."`
	linearWriteFlags
}

func (c linearAssignCmd) Run(g *Globals, l *linearCmd) error {
	return linearUpdateCmd{
		IssueKey:         c.IssueKey,
		UpdateParams:     linear.UpdateParams{Assignee: c.User, State: c.State},
		linearWriteFlags: c.linearWriteFlags,
	}.Run(g, l)
}

type linearRelateCmd struct {
	IssueKey string `arg:"" name:"issue" help:"Issue key."`
	Blocks   string `xor:"rel" required:"" help:"Issue key this issue blocks."`
	Related  string `xor:"rel" required:"" help:"Issue key this issue is related to."`
	linearWriteFlags
}

func (c linearRelateCmd) Run(g *Globals, l *linearCmd) error {
	typ, other := linear.RelBlocks, c.Blocks
	if c.Related != "" {
		typ, other = linear.RelRelated, c.Related
	}
	return c.mutate(g, l, c.IssueKey, func(ctx context.Context, cl *linear.Client) (linear.Mutation, error) {
		return cl.PlanRelate(ctx, c.IssueKey, typ, strings.ToUpper(other), c.id())
	})
}
