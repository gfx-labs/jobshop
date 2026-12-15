package tracker

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// FireTriggerEvent fires tr; ev is the event that fired it, nil for a
// poll. Its fields are the event template var (empty on a poll).
func (s *Service) FireTriggerEvent(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev triggers.Event) (domain.Ticket, error) {
	a, err := triggers.PlanEvent(cfg, name, tr, key, ev)
	if err != nil {
		return domain.Ticket{}, err
	}
	if a.Run != nil {
		run, _, err := s.d.StartRun(ctx, cfg, *a.Run, a.Meta)
		return run, err
	}
	t, err := store.Create(ctx, s.d.Store(), "controller", a.Ticket)
	if err != nil || a.Command == nil {
		return t, err
	}
	// The open record holds the trigger, so the command runs outside the
	// tick (JOB-103) and closes or flags the record when it ends. Its
	// timeout is the command's own, logged as a failure on the record.
	timeout := a.Command.Timeout
	s.d.OffCalls().Go("command\x00"+t.ID, "trigger_command", timeout+time.Minute, false, func(ctx context.Context) any {
		s.finishCommand(ctx, name, t, a.Command.Script, timeout)
		return nil
	})
	return t, nil
}

// FireFinding starts the trigger's workflow for one finding with key
// <key_prefix>:<signal>:<subject>, or the trigger's run key filled with
// the scan vars. existing is true when an open run already had that key
// (one started by hand or by another run, JOB-33).
func (s *Service) FireFinding(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, f triggers.Finding) (run domain.Ticket, existing bool, err error) {
	p, m, err := triggers.PlanFinding(cfg, name, tr, f, func(workflow, key string) (string, error) {
		return s.d.FindingTitle(ctx, cfg, tr, f, workflow, key)
	})
	if err != nil {
		return domain.Ticket{}, false, err
	}
	if tr.ScanStart(f.Signal) == "" {
		// The finding rides on the run so the learning can be written when
		// the run ends badly (JOB-224); a run that finishes done teaches nothing.
		detail := strings.TrimSpace(f.Detail)
		if len(detail) > 200 {
			detail = detail[:200] + "..."
		}
		m["signal"], m["subject"], m["detail"] = f.Signal, f.Subject, detail
	}
	return s.d.StartRun(ctx, cfg, p, m)
}

// finishCommand runs a trigger command and closes its record, or marks
// it needs-human with the output when the command fails.
func (s *Service) finishCommand(ctx context.Context, name string, t domain.Ticket, script string, timeout time.Duration) {
	out, runErr := s.runTriggerCommand(ctx, script, timeout)
	if runErr == nil {
		if out != "" {
			_, _ = store.AddComment(ctx, s.d.Store(), "controller", t.ID, "Output:\n```\n"+out+"\n```")
		}
		s.d.Log().InfoContext(ctx, "trigger command ran", "trigger", name, "ticket", t.ID)
		if _, err := store.Close(ctx, s.d.Store(), "controller", t.ID, nil, "done"); err != nil && s.d.Context().Err() == nil {
			s.d.Log().ErrorContext(ctx, "trigger command close", "trigger", name, "ticket", t.ID, "err", err)
		}
		return
	}
	s.d.Log().ErrorContext(ctx, "trigger command failed", "trigger", name, "ticket", t.ID, "err", runErr)
	body := fmt.Sprintf("Command failed: %v\n\nOutput:\n```\n%s\n```\nThe trigger fires again once this ticket is closed.", runErr, out)
	_, _ = store.AddComment(ctx, s.d.Store(), "controller", t.ID, body)
	if _, err := s.d.Store().Update(ctx, "controller", t.ID, store.Update{AddLabels: []string{triggers.NeedsHumanLabel}}); err != nil && s.d.Context().Err() == nil {
		s.d.Log().ErrorContext(ctx, "trigger command flag", "trigger", name, "ticket", t.ID, "err", err)
	}
}

// triggerOutputMax bounds the command output kept on the ticket.
const triggerOutputMax = 8 << 10

// runTriggerCommand runs script with sh in the root dir and returns its
// combined output, trimmed to its tail.
func (s *Service) runTriggerCommand(ctx context.Context, script string, timeout time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd, done := telemetry.ExecContext(ctx, "trigger-command", "sh", "-c", script)
	cmd.Dir = s.d.Root.Dir
	b, err := cmd.CombinedOutput()
	done(err)
	out := strings.TrimSpace(string(b))
	if len(out) > triggerOutputMax {
		out = "..." + out[len(out)-triggerOutputMax:]
	}
	if ctx.Err() != nil {
		s.d.OffCalls().CheckTimeout(ctx, "trigger_command", "command", timeout)
		return out, fmt.Errorf("timed out after %s", timeout)
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return out, fmt.Errorf("exit %d", exit.ExitCode())
	}
	return out, err
}
