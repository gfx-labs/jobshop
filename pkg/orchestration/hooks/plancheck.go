package hooks

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// ReadSetCurrent rejects a stale invocation even before running callback code.
func ReadSetCurrent(ctx context.Context, st store.Store, readSet map[string]int64) bool {
	for id, revision := range readSet {
		t, err := st.Get(ctx, id)
		if err != nil || t.Revision != revision {
			return false
		}
	}
	return true
}

// resolveReference resolves a callback's pool or workflow name in the live
// configuration and, for a workflow callback, within the scope its run
// accepted at start.
func resolveReference(cfg *config.Config, in Invocation, a *domain.RunAutomation, kind, name string) (string, error) {
	if in.Trigger != "" {
		return cfg.ResolveHookReference("triggers."+in.Trigger, kind, name)
	}
	if in.RunInput == nil {
		return "", fmt.Errorf("%w: run has no automation", domain.ErrConflict)
	}
	if err := CheckRunScope(a); err != nil {
		return "", err
	}
	scope := a.Scope
	if FollowsLive(cfg, in.RunInput.Workflow) {
		// The run follows the live configuration, references included.
		scope = nil
	}
	return cfg.ResolvePinnedHookReference("workflows."+in.RunInput.Workflow, kind, name, scope)
}

// CheckRunScope fails closed for a run2 pin whose run lost the scope it
// accepted at start; every callback path checks it, even with no references.
func CheckRunScope(a *domain.RunAutomation) error {
	if a == nil {
		return fmt.Errorf("%w: run has no automation", domain.ErrConflict)
	}
	if ScopedRunPin(a.Digest) && a.Scope == nil {
		return errors.New("run has no accepted reference scope")
	}
	return nil
}

// checkPlannedTargets re-resolves each planned ticket's action before a
// journaled graph is applied, as a reload since planning can narrow scope.
func checkPlannedTargets(cfg *config.Config, in Invocation, a *domain.RunAutomation) error {
	for _, ticket := range in.Plan.Tickets {
		var meta struct {
			Automation *struct {
				Action int `json:"action"`
			} `json:"automation"`
		}
		if len(ticket.Meta) > 0 {
			if err := DecodeJSON(ticket.Meta, &meta); err != nil {
				return err
			}
		}
		if meta.Automation == nil || meta.Automation.Action < 0 || meta.Automation.Action >= len(in.Actions) {
			if ticket.Kind == domain.KindRun {
				return fmt.Errorf("planned run %s has no action", ticket.ID)
			}
			continue // a step of a planned run, checked with that run
		}
		action := in.Actions[meta.Automation.Action]
		want := map[string]string{}
		switch {
		case ticket.Kind == domain.KindRun && action.Kind == "start_run":
			var f domain.RunFields
			if err := DecodeJSON(ticket.Fields, &f); err != nil {
				return err
			}
			w := cfg.Workflows[f.Workflow]
			// A workflow that follows the live callbacks moves the planned run to
			// them once it starts, so only a pinned one rechecks the digest.
			if (f.Automation != nil) != (w.OnStart != "") || f.Automation != nil && !FollowsLive(cfg, f.Workflow) && cfg.HookRunPins[f.Workflow] != f.Automation.Digest {
				return fmt.Errorf("planned workflow %s changed", f.Workflow)
			}
			want["workflow:"+action.Workflow] = f.Workflow
		case ticket.Kind == domain.KindStep && action.Kind == "start_step" && ticket.ParentID == in.Run:
			var f domain.StepFields
			if err := DecodeJSON(ticket.Fields, &f); err != nil {
				return err
			}
			if action.Placement != nil {
				// The ticket sits on the top option; each option is rechecked
				// below, the plan keeps them sorted by weight.
				if f.Placement == nil || len(f.Placement.Options) != len(action.Placement.Options) {
					return fmt.Errorf("planned step %s lost its placement", action.ID)
				}
				planned := map[string]int{}
				for _, o := range f.Placement.Options {
					planned[o.Pool]++
				}
				for _, o := range action.Placement.Options {
					resolved, err := resolveReference(cfg, in, a, "pool", o.Pool)
					if err != nil {
						return fmt.Errorf("planned pool %q: %w", o.Pool, err)
					}
					if planned[resolved]--; planned[resolved] < 0 {
						return fmt.Errorf("planned pool %q now resolves to %s, not a planned option", o.Pool, resolved)
					}
				}
			} else {
				want["pool:"+action.Pool] = ticket.Pool
				if f.Type == domain.StepScript {
					want["pool:"+action.Pool] = f.ScriptPool
				}
				if f.CommandSpec != nil {
					want["pool:"+action.Pool] = f.CommandSpec.Pool
				}
			}
			if action.RetryPool != "" || f.RetryPool != "" {
				want["pool:"+action.RetryPool] = f.RetryPool
			}
		case ticket.Kind == domain.KindTask && action.Kind == "create_ticket" && action.Pool != "":
			want["pool:"+action.Pool] = ticket.Pool
		default:
			continue // a step of a planned static run, from buildRun, or a task without a pool
		}
		for ref, planned := range want {
			kind, name, _ := strings.Cut(ref, ":")
			resolved, err := resolveReference(cfg, in, a, kind, name)
			if err != nil {
				return fmt.Errorf("planned %s %q: %w", kind, name, err)
			}
			if resolved != planned {
				return fmt.Errorf("planned %s %q now resolves to %s, not %s", kind, name, resolved, planned)
			}
		}
	}
	return nil
}

// CheckPlan revalidates a journaled graph against the current runtime
// and open run keys before the controller applies it under the run lock.
func (rt *Runtime) CheckPlan(ctx context.Context, st store.Store, in Invocation, automation *domain.RunAutomation) error {
	program := rt.Programs[in.Entry]
	if program == nil {
		return errors.New("planned hook removed from active configuration")
	}
	pinned := program.Digest() == in.Digest
	if in.Run != "" {
		if in.RunInput == nil {
			return errors.New("planned workflow hook has no accepted run input")
		}
		pinned = RunAllowed(rt.Programs, rt.Config, in.RunInput.Workflow, in.Digest)
	}
	if !pinned {
		return errors.New("planned hook manifest changed: restore the accepted configuration before applying actions")
	}
	// A run pin survives unrelated reloads, so recheck every pool the plan
	// can route a ticket to or run a step in: its pool, a step's retry,
	// script and command pools, and placements.
	for _, ticket := range in.Plan.Tickets {
		pools := []string{ticket.Pool}
		if ticket.Kind == domain.KindStep {
			var f domain.StepFields
			if err := DecodeJSON(ticket.Fields, &f); err != nil {
				return err
			}
			pools = append(pools, f.RetryPool, f.ScriptPool)
			if f.CommandSpec != nil {
				pools = append(pools, f.CommandSpec.Pool)
			}
			if f.Placement != nil {
				for _, option := range f.Placement.Options {
					pools = append(pools, option.Pool)
				}
			}
		}
		for _, name := range pools {
			if name == "" {
				continue
			}
			if pool, ok := rt.Config.Pools[name]; !ok || pool.Project != ticket.Project {
				return fmt.Errorf("planned pool %s changed: restore it before applying actions", name)
			}
		}
	}
	if err := checkPlannedTargets(rt.Config, in, automation); err != nil {
		return fmt.Errorf("%w: restore the accepted configuration before applying actions", err)
	}
	for _, ticket := range in.Plan.Tickets {
		if ticket.Kind != domain.KindRun {
			continue
		}
		var fields domain.RunFields
		if err := DecodeJSON(ticket.Fields, &fields); err != nil {
			return err
		}
		if fields.Key == "" {
			continue
		}
		existing, err := store.OpenRun(ctx, st, fields.Workflow, fields.Key)
		if err == nil && existing.ID != ticket.ID {
			return errors.New("a run with the planned workflow and key was created before this batch committed")
		}
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return err
		}
	}
	return nil
}
