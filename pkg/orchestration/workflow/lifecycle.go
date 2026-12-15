package workflow

import (
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// GateHold is the defer_until of a step with a when condition until its
// needs finish (#385): far enough out that nothing claims it, and inside
// int64 nanoseconds (JOB-58).
func GateHold() time.Time { return time.Date(2200, 1, 1, 0, 0, 0, 0, time.UTC) }

// RunNeedsCheck reports whether a sweep snapshot requires a fresh locked check.
func RunNeedsCheck(run domain.Ticket, steps []domain.Ticket) bool {
	f, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil || f.State != domain.RunRunning {
		return true // includes needs_human runs whose escalation may be missing
	}
	return RunDecision(f, steps) != "" || slices.ContainsFunc(steps, func(s domain.Ticket) bool {
		return (s.Status != domain.StatusClosed && s.DeferUntil.Equal(GateHold())) || RetryAttempt(s) > 0
	})
}

// RunDecision is shared by the sweep snapshot and the synchronous step path.
// An empty decision leaves the run alone. Hooks own automated completion.
func RunDecision(f domain.RunFields, steps []domain.Ticket) string {
	if f.State == domain.RunNeedsHuman {
		return domain.RunNeedsHuman
	}
	if f.State != domain.RunRunning {
		return ""
	}
	finished := len(steps) > 0 && f.Automation == nil
	for _, step := range steps {
		if domain.StepExhausted(step) {
			return domain.RunNeedsHuman
		}
		finished = finished && domain.StepFinished(step)
	}
	if finished {
		return domain.RunDone
	}
	return ""
}

// GateDecision opens or skips one step whose dependencies finished.
type GateDecision struct {
	ID, Name, Source, Outcome, Want string
	Open                            bool
}

// Gates decides one pass. Skips can unblock more gates on the next snapshot.
func Gates(steps []domain.Ticket) []GateDecision {
	byID := map[string]domain.Ticket{}
	fields := map[string]domain.StepFields{}
	for _, s := range steps {
		if f, err := domain.DecodeFields[domain.StepFields](s); err == nil {
			byID[f.Step], fields[f.Step] = s, f
		}
	}
	var decisions []GateDecision
	for name, f := range fields {
		s := byID[name]
		if f.When == nil || s.Status == domain.StatusClosed || !s.DeferUntil.Equal(GateHold()) {
			continue
		}
		ready := true
		for _, n := range f.Needs {
			if !domain.StepFinished(byID[n]) {
				ready = false
			}
		}
		if !ready {
			continue
		}
		gate := byID[f.When.Step]
		outcome := fields[f.When.Step].Outcome
		decisions = append(decisions, GateDecision{ID: s.ID, Name: name, Source: f.When.Step, Outcome: outcome, Want: f.When.Outcome, Open: gate.Resolution == "done" && outcome == f.When.Outcome})
	}
	return decisions
}

// RetryAttempt returns the failed attempt that requires a pool move, or zero.
func RetryAttempt(s domain.Ticket) int {
	if s.Kind != domain.KindStep || s.Status != domain.StatusOpen {
		return 0
	}
	sf, err := domain.DecodeFields[domain.StepFields](s)
	if err != nil || sf.RetryPool == "" || s.Pool == sf.RetryPool {
		return 0
	}
	return sf.Failures
}
