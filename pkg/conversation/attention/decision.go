package attention

import (
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TargetLabel replaces ProposedLabel when a planner proposal is approved.
const TargetLabel = "target"

// Proposal is a decision ticket's proposal issue: a GitHub issue, a Linear
// issue key (meta.linear.issue, JOB-17), or a provider-neutral meta.issue
// reference (such as Azure DevOps Boards).
type Proposal struct {
	Repo     string
	Issue    int
	Linear   string
	External domain.IssueRef
}

func (r Proposal) String() string {
	if !r.External.IsZero() {
		return r.External.String()
	}
	if r.Linear != "" {
		return r.Linear
	}
	return fmt.Sprintf("%s#%d", r.Repo, r.Issue)
}

func proposalOf(t domain.Ticket, issueNumber func(any) int) (Proposal, bool) {
	if ref, ok := domain.DecodeMeta[domain.IssueRef](t.Meta, domain.MetaIssue); ok && !ref.IsZero() {
		switch ref.Provider {
		case "linear":
			return Proposal{Linear: ref.Key}, true
		case "github":
			n := issueNumber(ref.Key)
			return Proposal{Repo: ref.Scope, Issue: n}, ref.Scope != "" && n > 0
		default:
			return Proposal{External: ref}, true
		}
	}
	if issue := domain.MetaString(t.Meta, "linear", "issue"); issue != "" {
		return Proposal{Linear: issue}, true
	}
	gh, ok := domain.DecodeMeta[struct {
		Repo  string `json:"repo"`
		Issue any    `json:"issue"`
	}](t.Meta, "github")
	if !ok {
		return Proposal{}, false
	}
	n := issueNumber(gh.Issue)
	return Proposal{Repo: gh.Repo, Issue: n}, gh.Repo != "" && n > 0
}

// Decision describes the issue and ticket changes for a planner proposal.
// The controller supplies the provider's issue number parser and performs the writes.
type Decision struct {
	Ref                      Proposal
	HasIssue                 bool
	Resolution, IssueComment string
	ticket, comment, note    string
	issueNumber              func(any) int
}

// PlanDecision validates the action before any issue or ticket is changed.
func PlanDecision(t domain.Ticket, p rpc.DecisionResolveParams, who string, issueNumber func(any) int) (Decision, error) {
	if !slices.Contains(t.Labels, ProposedLabel) {
		return Decision{}, fmt.Errorf("%w: %s is not a decision (no %s label)", domain.ErrInvalid, t.ID, ProposedLabel)
	}
	if t.Status == domain.StatusClosed {
		return Decision{}, fmt.Errorf("%w: %s is already closed (%s)", domain.ErrClosed, t.ID, t.Resolution)
	}
	ref, ok := proposalOf(t, issueNumber)
	if !ok && p.Action != rpc.DecisionDismiss {
		return Decision{}, fmt.Errorf("%w: %s has no meta.github repo and issue or meta.linear issue", domain.ErrInvalid, t.ID)
	}
	d := Decision{Ref: ref, HasIssue: ok, ticket: t.ID, issueNumber: issueNumber}
	if note := strings.TrimSpace(p.Note); note != "" {
		d.note = "\n\n" + note
	}
	switch p.Action {
	case rpc.DecisionApprove:
		d.Resolution = "approved"
		d.IssueComment = fmt.Sprintf("Approved as target by %s.", who) + d.note
		d.comment = fmt.Sprintf("Approved: %s relabeled %s -> %s.", ref, ProposedLabel, TargetLabel)
	case rpc.DecisionReject:
		d.Resolution = "rejected"
		d.IssueComment = fmt.Sprintf("Rejected by %s.", who) + d.note
		d.comment = fmt.Sprintf("Rejected: %s closed as not planned.", ref)
	case rpc.DecisionDismiss:
		d.Resolution = "dismissed"
		d.comment = "Dismissed: not now. The proposal issue is left as is."
	default:
		return Decision{}, fmt.Errorf("%w: action must be approve, reject or dismiss", domain.ErrInvalid)
	}
	return d, nil
}

// IssueChange is a GitHub request in a proposal decision. Only removing
// a label that is already absent can succeed on a not-found response.
type IssueChange struct {
	Method, Path string
	Body         any
	AllowMissing bool
}

// GitHubChanges plans the ordered writes. A dismissal, Linear, or external
// tracker proposal never changes a GitHub issue directly here.
func (d Decision) GitHubChanges() []IssueChange {
	if !d.HasIssue || d.Ref.Linear != "" || !d.Ref.External.IsZero() {
		return nil
	}
	base := fmt.Sprintf("/repos/%s/issues/%d", d.Ref.Repo, d.Ref.Issue)
	comment := IssueChange{Method: http.MethodPost, Path: base + "/comments", Body: struct {
		Body string `json:"body"`
	}{d.IssueComment}}
	switch d.Resolution {
	case "approved":
		labels := struct {
			Labels []string `json:"labels"`
		}{[]string{TargetLabel}}
		return []IssueChange{
			{Method: http.MethodPost, Path: base + "/labels", Body: labels},
			{Method: http.MethodDelete, Path: base + "/labels/" + url.PathEscape(ProposedLabel), AllowMissing: true},
			comment,
		}
	case "rejected":
		closeIssue := struct {
			State  string `json:"state"`
			Reason string `json:"state_reason"`
		}{"closed", "not_planned"}
		return []IssueChange{comment, {Method: http.MethodPatch, Path: base, Body: closeIssue}}
	default:
		return nil
	}
}

// TicketComment is rendered after the provider write, using the current intake state.
func (d Decision) TicketComment(intakeState func(string) string) string {
	comment := d.comment
	if d.Resolution == "approved" && d.Ref.Linear != "" {
		comment += " Open sub-issues moved to " + intakeState(d.Ref.Linear) + "."
	}
	return comment + d.note
}

// Waiting reports whether this open ticket should resume when the decision closes.
func (d Decision) Waiting(t domain.Ticket, now time.Time) bool {
	if !d.HasIssue || t.ID == d.ticket || !t.DeferUntil.After(now) || (t.Kind != domain.KindTask && t.Kind != domain.KindStep) {
		return false
	}
	ref := d.Ref
	if r, ok := proposalOf(t, d.issueNumber); ok && strings.EqualFold(r.Repo, ref.Repo) && r.Issue == ref.Issue && strings.EqualFold(r.Linear, ref.Linear) && strings.EqualFold(r.External.CanonicalKey(), ref.External.CanonicalKey()) {
		return true
	}
	text := t.Title + "\n" + t.Body
	if !ref.External.IsZero() {
		return strings.Contains(strings.ToLower(text), strings.ToLower(ref.External.CanonicalKey())) || ContainsKey(text, "#"+ref.External.Key)
	}
	if ref.Linear != "" {
		return ContainsKey(text, ref.Linear)
	}
	return strings.Contains(strings.ToLower(text), strings.ToLower(ref.String())) || ContainsKey(text, fmt.Sprintf("#%d", ref.Issue))
}

// ContainsKey matches a short issue reference ending at the last digit: #1 or JOB-1, not #12 or JOB-12.
func ContainsKey(text, key string) bool {
	if key == "" {
		return false
	}
	lt, lk := strings.ToLower(text), strings.ToLower(key)
	for i := 0; ; {
		j := strings.Index(lt[i:], lk)
		if j < 0 {
			return false
		}
		end := i + j + len(lk)
		if end == len(lt) || lt[end] < '0' || lt[end] > '9' {
			return true
		}
		i = end
	}
}

// LinearIntakeState is the first of linear_intake_states for the key's
// team, read from the linear_issue_no_run scan signal; Todo without one.
func LinearIntakeState(cfg *config.Config, team string) string {
	for _, name := range slices.Sorted(maps.Keys(cfg.Triggers)) {
		for _, sig := range cfg.Triggers[name].When.Scan {
			if sig.Signal != config.SignalLinearIssueNoRun || !strings.EqualFold(sig.Team, team) {
				continue
			}
			if s := config.SplitList(sig.States); len(s) > 0 {
				return s[0]
			}
		}
	}
	return "Todo"
}

// AzDOIntakeState returns the first configured intake state for project from
// any azdo_issue_no_run scan signal, or "" when none is configured.
func AzDOIntakeState(cfg *config.Config, project string) string {
	for _, name := range slices.Sorted(maps.Keys(cfg.Triggers)) {
		for _, sig := range cfg.Triggers[name].When.Scan {
			if sig.Signal != config.SignalAzDOIssueNoRun || !strings.EqualFold(sig.Project, project) {
				continue
			}
			if s := config.SplitList(sig.States); len(s) > 0 {
				return s[0]
			}
		}
	}
	return ""
}
