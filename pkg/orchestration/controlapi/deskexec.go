package controlapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// MaxDeskExecOutput bounds a desk command's stdout kept in the result.
const MaxDeskExecOutput = 1 << 20

// deskExec runs a desk_commands entry for a Desk plugin (#542): sh -c in
// the root dir, the input as JSON on stdin like hooks (#188). A non-zero
// exit or a timeout is an error. Every run is logged with the actor; with
// a ticket it also gets a desk_exec history row.
func (c *Service) deskExec(ctx context.Context, sc rpc.Whoami, p rpc.DeskExecParams) (any, error) {
	if err := RequireAdmin(sc, "desk exec"); err != nil {
		return nil, err
	}
	cfg := c.Config()
	dc, ok := cfg.DeskCommands[p.Name]
	if !ok {
		return nil, fmt.Errorf("%w: desk command %q", domain.ErrNotFound, p.Name)
	}
	if p.Ticket != "" {
		if _, err := c.Store.Get(ctx, p.Ticket); err != nil {
			return nil, err
		}
	}
	in := []byte(p.Input)
	if len(bytes.TrimSpace(in)) == 0 {
		in = []byte("null")
	}
	if !json.Valid(in) {
		return nil, fmt.Errorf("%w: input is not JSON", domain.ErrInvalid)
	}
	var res rpc.DeskExecResult
	var exit int
	var runErr error
	if dc.Handler != "" {
		res, exit, runErr = c.RunDeskHandler(ctx, cfg, p.Name, dc, in)
	} else {
		res, exit, runErr = c.runDeskCommand(ctx, dc, in)
	}
	c.Log.InfoContext(ctx, "desk exec", "name", p.Name, "actor", sc.Actor, "ticket", p.Ticket, "exit", exit, "err", runErr)
	if p.Ticket != "" {
		d := map[string]any{"name": p.Name, "exit": exit}
		if runErr != nil {
			d["error"] = runErr.Error()
		}
		if err := c.Store.Record(ctx, sc.Actor, p.Ticket, "desk_exec", d); err != nil {
			return nil, err
		}
	}
	if runErr != nil {
		return nil, runErr
	}
	return res, nil
}

func (c *Service) runDeskCommand(ctx context.Context, dc config.DeskCommand, in []byte) (rpc.DeskExecResult, int, error) {
	ctx, cancel := context.WithTimeout(ctx, config.Duration(dc.Timeout, 30*time.Second))
	defer cancel()
	// No pool applies to Desk exec: it runs unisolated in the root dir,
	// through proc.Start for the process-group kill (#810).
	var stdout bytes.Buffer
	var stderr strings.Builder
	exit, signal, err := c.RunDeskShell(ctx, dc.Command, bytes.NewReader(in), &stdout, &stderr)
	if ctx.Err() != nil {
		return rpc.DeskExecResult{}, -1, fmt.Errorf("desk command timed out after %s", config.Duration(dc.Timeout, 30*time.Second))
	}
	if err != nil {
		return rpc.DeskExecResult{}, -1, fmt.Errorf("desk command: %w", err)
	}
	if exit != 0 || signal != "" {
		reason := fmt.Sprint(exit)
		if signal != "" {
			reason = "signal " + signal
		}
		return rpc.DeskExecResult{}, exit, fmt.Errorf("desk command exited %s: %s", reason, activity.Truncate(strings.TrimSpace(stderr.String())))
	}
	out := stdout.Bytes()
	if len(out) > MaxDeskExecOutput {
		return rpc.DeskExecResult{}, 0, fmt.Errorf("desk command output over %d bytes", MaxDeskExecOutput)
	}
	if t := bytes.TrimSpace(out); len(t) > 0 && json.Valid(t) {
		return rpc.DeskExecResult{Output: t}, 0, nil
	}
	return rpc.DeskExecResult{Text: string(out)}, 0, nil
}
