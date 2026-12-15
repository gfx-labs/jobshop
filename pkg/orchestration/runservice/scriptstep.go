package runservice

import (
	"context"
	"errors"
	"fmt"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/stepexec"
)

// Scripts reads the live callback runtime only inside a running attempt.
type Scripts struct {
	Store interface {
		Get(context.Context, string) (domain.Ticket, error)
		Children(context.Context, string) ([]domain.Ticket, error)
	}
	FollowLive   func(context.Context, domain.Ticket, domain.RunFields) (domain.Ticket, domain.RunFields, error)
	CurrentHooks func() *hooks.Runtime
}

// Inputs loads the run and step envelopes and the program the run
// pinned. A run of a pin_callbacks workflow whose callback code changed
// since it started fails the attempt rather than running new code against
// old state.
func (c Scripts) Inputs(ctx context.Context, t domain.Ticket, sf domain.StepFields) (stepexec.ScriptInputs, error) {
	runTicket, err := c.Store.Get(ctx, sf.Run)
	if err != nil {
		return stepexec.ScriptInputs{}, err
	}
	rf, err := domain.DecodeFields[domain.RunFields](runTicket)
	if err != nil {
		return stepexec.ScriptInputs{}, err
	}
	if rf.Automation == nil {
		return stepexec.ScriptInputs{}, errors.New("script step outside a callback workflow")
	}
	// A workflow that follows the live callbacks moves the run to them first.
	if runTicket, rf, err = c.FollowLive(ctx, runTicket, rf); err != nil {
		return stepexec.ScriptInputs{}, err
	}
	runtime := c.CurrentHooks()
	if !hooks.RunAllowed(runtime.Programs, runtime.Config, rf.Workflow, rf.Automation.Digest) {
		return stepexec.ScriptInputs{}, errors.New("workflow callback code changed since the run started: restore it or cancel the run")
	}
	program := runtime.Programs[sf.ScriptHook]
	if program == nil {
		return stepexec.ScriptInputs{}, fmt.Errorf("callback %s is not loaded", sf.ScriptHook)
	}
	children, err := c.Store.Children(ctx, sf.Run)
	if err != nil {
		return stepexec.ScriptInputs{}, err
	}
	run := &hooks.Run{ID: runTicket.ID, Workflow: rf.Workflow, Key: rf.Key, Project: runTicket.Project, Inputs: rf.Inputs, Vars: rf.Vars, State: rf.State, Steps: []hooks.Step{}}
	var step hooks.Step
	for _, child := range children {
		if child.Kind != domain.KindStep {
			continue
		}
		in, err := hooks.StepInput(child)
		if err != nil {
			return stepexec.ScriptInputs{}, err
		}
		run.Steps = append(run.Steps, in)
		if child.ID == t.ID {
			step = in
		}
	}
	return stepexec.ScriptInputs{Run: run, Step: &step, Program: program}, nil
}
