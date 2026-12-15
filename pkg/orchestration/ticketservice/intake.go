package ticketservice

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Intake hooks (#288): Linear issue text is untrusted. Before it reaches
// a prompt (a run started for a Linear issue, a Linear comment delivered
// to a subscriber) the on: intake hooks read it. Anything but allow keeps
// it out: the run is not started or the comment not delivered, the Linear
// issue gets the needs-human label and a needs-human ticket lands on the
// attention list. Closing that ticket done approves the issue's text.

// intakeExtra is hooks.GuardEvent.Extra for on: intake.
type intakeExtra struct {
	Source string `json:"source"`
	Issue  string `json:"issue"`
	Author string `json:"author,omitempty"`
	Text   string `json:"text"`
}

func hasIntakeHooks(cfg *config.Config) bool {
	return slices.ContainsFunc(cfg.Hooks, func(h config.Hook) bool { return h.On == config.HookIntake })
}

// intake runs the intake hooks on x and handles a refusal. key names the
// decision so a human's answer on the filed ticket is found again. It
// returns the answer; allow means the text may reach a prompt.
func (s *Service) intake(ctx context.Context, cfg *config.Config, project, key string, x intakeExtra) hooks.Answer {
	if r, ok := s.AskedHuman(ctx, key); ok {
		return hooks.Answer{Decision: r.Decision, Reason: r.Reason}
	}
	raw, err := json.Marshal(x)
	if err != nil {
		return hooks.Answer{Decision: domain.GuardDeny, Reason: "intake event: " + err.Error()}
	}
	a := s.RunHooks(ctx, cfg, hooks.GuardEvent{On: config.HookIntake, Target: x.Issue, Project: project, Extra: raw})
	if a.Decision != domain.GuardAllow {
		s.refuseIntake(ctx, cfg, project, key, x, a)
	}
	return a
}

// intakeIssue checks a Linear issue's title, description and comments
// before a run starts for it. A read failure is deny (fail closed).
func (s *Service) intakeIssue(ctx context.Context, cfg *config.Config, project, key string) hooks.Answer {
	x := intakeExtra{Source: "run_start", Issue: key}
	is, err := s.linearIssue(ctx, cfg, key)
	if err != nil {
		a := hooks.Answer{Decision: domain.GuardDeny, Reason: "intake: read " + key + ": " + err.Error()}
		s.refuseIntake(ctx, cfg, project, "intake/"+key, x, a)
		return a
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s\n\n%s\n", is.Title, is.Description)
	for _, cm := range is.Comments {
		if cm.Self {
			continue
		}
		fmt.Fprintf(&b, "\n[%s] %s:\n%s\n", cm.CreatedAt.UTC().Format(time.RFC3339), cm.Author, cm.Body)
	}
	x.Text = b.String()
	return s.intake(ctx, cfg, project, "intake/"+key, x)
}

// IntakeRun gates a run start for a Linear workflow. Started from a pass
// (a trigger), the Linear read and the hooks run outside the tick like a
// check (JOB-103): the start returns triggers.ErrCheckPending and the replay has
// the answer.
func (s *Service) IntakeRun(ctx context.Context, cfg *config.Config, plan workflow.RunPlan) error {
	if plan.Workflow.Tracker != config.TrackerLinear || !hasIntakeHooks(cfg) {
		return nil
	}
	key := domain.MetaString(plan.Meta, "linear", "issue")
	res, err := triggers.OffTick(ctx, triggers.Need{
		Key: "intake\x00" + plan.Project + "\x00" + key, Poller: "intake", Timeout: intakeTimeout,
		Run: func(ctx context.Context) triggers.Result {
			return triggers.Result{Val: s.intakeIssue(ctx, cfg, plan.Project, key)}
		},
	})
	if err != nil {
		return err
	}
	a, _ := res.Val.(hooks.Answer)
	if a.Decision == domain.GuardAllow {
		return nil
	}
	return fmt.Errorf("%w: intake hook %s for %s: %s", rpc.ErrForbidden, a.Decision, key, a.Reason)
}

// intakeTimeout bounds an intake check: the Linear read and the hooks,
// each with its own timeout.
const intakeTimeout = 5 * time.Minute

func (s *Service) linearIssue(ctx context.Context, cfg *config.Config, key string) (linear.Issue, error) {
	cl, err := s.LinearClient(cfg, key)
	if err != nil {
		return linear.Issue{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	return cl.GetIssue(ctx, key)
}

// refuseIntake labels the Linear issue needs-human and files one
// needs-human ticket per key; ask_human also labels it a question.
func (s *Service) refuseIntake(ctx context.Context, cfg *config.Config, project, key string, x intakeExtra, a hooks.Answer) {
	s.Log.InfoContext(ctx, "intake refused", "issue", x.Issue, "source", x.Source, "decision", a.Decision, "reason", a.Reason)
	if cl, err := s.LinearClient(cfg, x.Issue); err != nil {
		s.Log.WarnContext(ctx, "intake: label", "issue", x.Issue, "err", err)
	} else {
		lctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := cl.AddLabel(lctx, x.Issue, triggers.NeedsHumanLabel)
		cancel()
		if err != nil {
			s.Log.WarnContext(ctx, "intake: label", "issue", x.Issue, "err", err)
		}
	}
	open, err := s.Store.List(ctx, store.Filter{MetaPack: HookMetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
	if err == nil && len(open) > 0 && open[0].Status != domain.StatusClosed {
		return
	}
	meta, err := json.Marshal(map[string]map[string]string{HookMetaPack: {"key": key}, "linear": {"issue": x.Issue}})
	if err != nil {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "An intake hook refused Linear issue %s text (%s): %s\n\nReason: %s\n", x.Issue, x.Source, a.Decision, a.Reason)
	if x.Author != "" {
		fmt.Fprintf(&b, "Author: %s\n", x.Author)
	}
	labels := []string{triggers.NeedsHumanLabel}
	if a.Decision == domain.GuardAskHuman {
		labels = append(labels, attention.QuestionLabel)
		b.WriteString("\nQuestion: may this text reach an agent prompt?")
	}
	b.WriteString("\nClose done to allow it, close with any other resolution to keep it out.")
	if project == "" {
		project = cfg.DefaultProject
	}
	prio := 1
	if _, err := s.Store.Create(ctx, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Intake refused for " + x.Issue,
		Body: b.String(), Priority: &prio, Labels: labels, Meta: meta,
	}); err != nil {
		s.Log.WarnContext(ctx, "intake: file ticket", "issue", x.Issue, "err", err)
	}
}
