package knowledge

import (
	"context"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// TicketScope is the narrowest scope a ticket names: its repo (from its
// meta or its run's), else its pool, else global.
func TicketScope(ctx context.Context, st store.Store, t domain.Ticket) string {
	repoScope := func(t domain.Ticket) string {
		repo := domain.MetaString(t.Meta, "github", "repo")
		if repo == "" {
			return ""
		}
		s, _ := domain.ParseScope(domain.RepoScope(repo))
		return s
	}
	if s := repoScope(t); s != "" {
		return s
	}
	if t.ParentID != "" {
		if p, err := st.Get(ctx, t.ParentID); err == nil {
			if s := repoScope(p); s != "" {
				return s
			}
		}
	}
	if t.Pool != "" {
		if s, err := domain.ParseScope(domain.PoolScope(t.Pool)); err == nil {
			return s
		}
	}
	return domain.ScopeGlobal
}

// ControllerLearning associates a finding with the ticket and its worker.
func ControllerLearning(ctx context.Context, st store.Store, kind string, t domain.Ticket, summary, fix string) domain.Learning {
	l := domain.Learning{
		Kind: kind, Summary: summaryText(summary), Fix: summaryText(fix), Scope: TicketScope(ctx, st, t),
		Ticket: t.ID, Source: domain.LearningSourceController,
	}
	if t.Kind == domain.KindStep || t.Kind == domain.KindTask {
		l.Session = t.Holder
	}
	return l
}

func summaryText(s string) string {
	const n = 500
	s = strings.TrimSpace(s)
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

// StepName is "<step> of <workflow> run <id>" for a run's step, else the id.
func StepName(ctx context.Context, st store.Store, t domain.Ticket) string {
	sf, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil || t.Kind != domain.KindStep || sf.Step == "" {
		return t.ID
	}
	wf := ""
	if r, err := st.Get(ctx, t.ParentID); err == nil {
		if rf, err := domain.DecodeFields[domain.RunFields](r); err == nil {
			wf = rf.Workflow + " "
		}
	}
	return fmt.Sprintf("step %s (%s) of %srun %s", sf.Step, t.ID, wf, t.ParentID)
}

// StepFailure describes a failed close or release with the worker's reason.
func StepFailure(ctx context.Context, st store.Store, t domain.Ticket, how, reason string) string {
	sf, _ := domain.DecodeFields[domain.StepFields](t)
	s := fmt.Sprintf("%s %s (failure %d/%d)", StepName(ctx, st, t), how, sf.Failures, sf.Retries)
	if reason = strings.TrimSpace(reason); reason != "" {
		s += ": " + reason
	}
	return s
}

// ReviewFinding includes the reviewer's last comment when reviewing another ticket.
func ReviewFinding(ctx context.Context, st store.Store, step domain.Ticket, reviewerTicket string) string {
	s := ReviewFindingPrefix + StepName(ctx, st, step)
	if reviewerTicket != "" && reviewerTicket != step.ID {
		if cs, err := store.Comments(ctx, st, reviewerTicket); err == nil && len(cs) > 0 {
			s += ": " + cs[len(cs)-1].Body
		}
	}
	return s
}

// RunCause says why a run needs a human: its hook error, else the failure
// note or last comment of its exhausted step.
func RunCause(ctx context.Context, s store.Store, run string, f domain.RunFields, failedReason func(domain.Ticket) string) string {
	if f.HookError != "" {
		return "hook error: " + f.HookError
	}
	steps, err := store.Children(ctx, s, run)
	if err != nil {
		return ""
	}
	for _, st := range steps {
		if !domain.StepExhausted(st) {
			continue
		}
		cause := failedReason(st)
		if cause == "" {
			if cs, err := store.Comments(ctx, s, st.ID); err == nil && len(cs) > 0 {
				cause = cs[len(cs)-1].Body
			}
		}
		sf, _ := domain.DecodeFields[domain.StepFields](st)
		return "step " + sf.Step + " failed: " + cause
	}
	return ""
}
