package hooksvc

import (
	"context"
	"fmt"
	"maps"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// ResumeHook restarts a run only after the engine checks external outcomes.
// The caller holds runMu.
func (s *Service) ResumeHook(ctx context.Context, actor string, run domain.Ticket, fields domain.RunFields) (bool, error) {
	if err := hooks.CheckRunScope(fields.Automation); err != nil {
		return false, err
	}
	key, err := s.Resume(ctx, run.ID, fields.Workflow, fields.Automation.Digest)
	if err != nil || key == "" {
		return false, err
	}
	if _, err := s.deps.SetRunState(ctx, actor, run, fields, domain.RunRunning, ""); err != nil {
		return false, err
	}
	_, _ = store.AddComment(ctx, s.tickets, actor, run.ID, "Resumed automation invocation "+key+" with recorded completed calls.")
	return true, nil
}

// runOnLive reports whether a callback run already runs under the live
// manifest: its pin, entry points and recorded reference scope match the
// active configuration. The scope is not part of the pin, so a reload that
// only adds or removes a pool or workflow reference also moves the run.
func runOnLive(lc *hooks.Runtime, f domain.RunFields) bool {
	w, ok := lc.Config.Workflows[f.Workflow]
	a := f.Automation
	if !ok || a == nil || !hooks.RunPinned(lc.Programs, lc.Config, f.Workflow, a.Digest) || a.OnStart != w.OnStart || a.OnStepCompleted != w.OnStepCompleted || a.Scope == nil {
		return false
	}
	live := lc.Config.HookScope("workflows." + f.Workflow)
	return maps.Equal(a.Scope.Pools, live.Pools) && maps.Equal(a.Scope.Workflows, live.Workflows)
}

// FollowLive moves an open run of a workflow that follows the live
// callbacks (no pin_callbacks, JOB-188) to the live manifest, so a reload
// never strands it. It returns the run as it stands after. A pinned
// workflow, or a run already on the live manifest, is returned as it is.
// The caller holds neither runMu nor any other lock.
func (s *Service) FollowLive(ctx context.Context, run domain.Ticket, f domain.RunFields) (domain.Ticket, domain.RunFields, error) {
	lc := s.CurrentHooks()
	if f.Automation == nil || !hooks.FollowsLive(lc.Config, f.Workflow) || runOnLive(lc, f) {
		return run, f, nil
	}
	s.deps.RunMu.Lock()
	defer s.deps.RunMu.Unlock()
	// The run may have moved since the caller read it.
	t, err := s.tickets.Get(ctx, run.ID)
	if err != nil {
		return run, f, err
	}
	cur, err := domain.DecodeFields[domain.RunFields](t)
	if err != nil {
		return t, cur, err
	}
	return s.FollowLiveLocked(ctx, t, cur)
}

// FollowLiveLocked is FollowLive for a caller that holds runMu.
func (s *Service) FollowLiveLocked(ctx context.Context, run domain.Ticket, f domain.RunFields) (domain.Ticket, domain.RunFields, error) {
	lc := s.CurrentHooks()
	if f.Automation == nil || run.Status == domain.StatusClosed || !hooks.FollowsLive(lc.Config, f.Workflow) || runOnLive(lc, f) {
		return run, f, nil
	}
	return s.RepinRun(ctx, "controller", run, f)
}

// RepinRun moves a callback workflow run to the live callback manifest: its
// pin, entries and the reference scope a callback may resolve. A pinned
// workflow's open runs otherwise stay stranded by a deploy, since the old
// manifest is gone; a workflow that follows the live callbacks calls this
// itself (FollowLive). The caller holds runMu, and for a pinned workflow has
// checked the admin socket. The run's progress (applied batches, completed
// steps) is kept; only the code and authority it runs under change, and the
// run says so.
func (s *Service) RepinRun(ctx context.Context, actor string, t domain.Ticket, f domain.RunFields) (domain.Ticket, domain.RunFields, error) {
	a := f.Automation
	if a == nil {
		return t, f, fmt.Errorf("%w: run %s is not a callback workflow run", domain.ErrInvalid, t.ID)
	}
	lc := s.CurrentHooks()
	w, ok := lc.Config.Workflows[f.Workflow]
	pin := lc.Config.HookRunPins[f.Workflow]
	if !ok || w.OnStart == "" || pin == "" {
		return t, f, fmt.Errorf("%w: workflow %s is no longer a loaded callback workflow, so run %s cannot be repinned: cancel it", domain.ErrInvalid, f.Workflow, t.ID)
	}
	if runOnLive(lc, f) {
		return t, f, nil // already on the live manifest
	}
	old := a.Digest
	next := *a
	next.OnStart, next.OnStepCompleted, next.Digest = w.OnStart, w.OnStepCompleted, pin
	next.Scope = lc.Config.HookScope("workflows." + f.Workflow)
	f.Automation = &next
	t, err := s.deps.WriteRunFields(ctx, actor, t, f, "")
	if err != nil {
		return t, f, err
	}
	detail := fmt.Sprintf("%s, was %s", pin, old)
	if pin == old {
		detail = pin + ", reference scope updated"
	}
	_, _ = store.AddComment(ctx, s.tickets, actor, t.ID, fmt.Sprintf("Repinned to the live callback manifest (%s) by %s.", detail, actor))
	s.deps.Log.InfoContext(ctx, "run repinned", "run", t.ID, "workflow", f.Workflow, "by", actor)
	return t, f, nil
}
