package control

import (
	"context"
	"fmt"
	"io"

	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// PromptPart preserves the public prompt format.
type PromptPart = sessionrun.PromptPart

// RuleEvent preserves the public command format.
type RuleEvent = sessionrun.RuleEvent

// Rule commands inherit the current pool isolation policy, just like the agent.
func (c *Controller) runRuleCommand(ctx context.Context, pool, command string, in io.Reader, out, stderr io.Writer) error {
	cfg := c.config()
	ic := hooksvc.Command{Argv: hooksvc.ShArgv(command), Pool: pool, Stdin: in, Stdout: out, Stderr: stderr, Name: "rule", Cfg: cfg}
	if !hooksvc.Isolates(cfg, pool) {
		ic.Pool, ic.Dir = "", c.root.Dir
	}
	ex, err := c.hooks().RunIsolated(ctx, ic)
	if err == nil && (ex.ExitCode != 0 || ex.Signal != "") {
		return fmt.Errorf("exit %s", hooksvc.ExitText(ex))
	}
	return err
}

// sessionPrompt shows the prompt a session's next turn would get, each
// part labeled by source (#205). The turn is the ticket the session
// holds, else the next ready ticket in its pool, else a message turn.
// It runs rule commands but changes nothing: the ticket stays
// unclaimed and a pending system turn stays pending.
func (c *Controller) sessionPrompt(ctx context.Context, sc scope, p rpc.SessionPromptParams) (any, error) {
	if err := requireAdmin(sc, "session prompt"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	sess, err := c.openSessionTicket(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	return c.sessions().Prompt(ctx, sess)
}
