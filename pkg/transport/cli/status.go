package cli

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type statusCmd struct {
	JSON bool `name:"json" help:"Print the status.summary result as JSON, the same body as Desk's GET /api/status."`
}

// Run prints the summary. It is not `jobshop system status`, which prints
// the controller's supervisor pass timings.
func (c statusCmd) Run(g *Globals) error {
	if c.JSON {
		return g.call(rpc.MethodStatusSummary, struct{}{}, nil)
	}
	var s rpc.StatusSummary
	if err := g.call(rpc.MethodStatusSummary, struct{}{}, &s); err != nil {
		return err
	}
	return writeStatus(stdout, s)
}

// writeStatus prints counts per section, then one line per item with its
// age at s.At. A section that could not be read says why, never 0.
func writeStatus(w io.Writer, s rpc.StatusSummary) error {
	var b strings.Builder
	p := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	age := func(t time.Time) string { return statusAge(s.At.Sub(t)) }

	p("status at %s", s.At.UTC().Format(time.RFC3339))

	switch {
	case !s.Targets.Available:
		p("targets: unavailable: %s", s.Targets.Reason)
	default:
		p("targets: %d", len(s.Targets.Items))
		for _, t := range s.Targets.Items {
			line := fmt.Sprintf("  %s %s", t.Ref, t.Title)
			if t.HasChecklist {
				line += fmt.Sprintf(" (%d/%d done)", t.Checked, t.Checked+t.Unchecked)
			}
			p("%s", line)
		}
	}

	switch {
	case !s.InFlight.Available:
		p("in flight: unavailable: %s", s.InFlight.Reason)
	default:
		p("in flight: %d runs", s.InFlight.Runs)
		for _, wf := range s.InFlight.Workflows {
			for _, r := range wf.Runs {
				line := fmt.Sprintf("  %s %s %s %s: %s (%s)", wf.Workflow, r.ID, r.State, orDash(r.Ref), r.Title, age(r.Since))
				for _, st := range r.Steps {
					line += fmt.Sprintf(" [%s %s", st.Name, st.Status)
					if st.Holder != "" {
						line += " " + st.Holder
					}
					if st.Wait != "" {
						line += " waiting: " + st.Wait
					}
					line += "]"
				}
				p("%s", line)
			}
		}
	}

	switch {
	case !s.Blocked.Available:
		p("blocked: unavailable: %s", s.Blocked.Reason)
	default:
		p("blocked: %d", len(s.Blocked.Items))
		for _, it := range s.Blocked.Items {
			line := fmt.Sprintf("  %s %s (%s)", it.ID, it.Title, age(it.Since))
			if it.Note != "" {
				line += ": " + it.Note
			}
			p("%s", line)
		}
	}

	switch {
	case !s.Merged.Available:
		p("merged: unavailable: %s", s.Merged.Reason)
	default:
		p("merged in the last %d days: %d PRs", rpc.StatusMergedDays, s.Merged.Count)
		for _, pr := range s.Merged.PRs {
			line := fmt.Sprintf("  %s#%d %s (%s)", pr.Repo, pr.Number, pr.URL, age(pr.At))
			if pr.Ref != "" {
				line += " for " + pr.Ref
			}
			p("%s", line)
		}
	}

	// Done runs with no merge evidence: finished is not merged.
	switch {
	case !s.CompletedRuns.Available:
		p("completed_runs: unavailable: %s", s.CompletedRuns.Reason)
	default:
		p("completed_runs (no merge evidence) in the last %d days: %d", rpc.StatusMergedDays, s.CompletedRuns.Count)
		for _, r := range s.CompletedRuns.Runs {
			p("  %s %s %s: %s (%s)", r.Workflow, r.ID, orDash(r.Ref), r.Title, age(r.At))
		}
	}

	switch {
	case !s.Decisions.Available:
		p("decisions: unavailable: %s", s.Decisions.Reason)
	default:
		p("decisions: %d", len(s.Decisions.Items))
		for _, d := range s.Decisions.Items {
			p("  %s %s: %s (%s)", d.Item.Kind, d.Item.ID, d.Item.Title, statusAge(time.Duration(d.AgeSeconds)*time.Second))
		}
	}

	_, err := io.WriteString(w, b.String())
	return err
}

// statusAge is a duration rounded to its largest unit: 5m, 3h, 2d.
func statusAge(d time.Duration) string {
	switch {
	case d < time.Minute:
		return "<1m"
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d/time.Hour))
	default:
		return fmt.Sprintf("%dd", int(d/(24*time.Hour)))
	}
}
