package ticketservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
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
	if _, err := store.Create(ctx, s.Store, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Intake refused for " + x.Issue,
		Body: b.String(), Priority: &prio, Labels: labels, Meta: meta,
	}); err != nil {
		s.Log.WarnContext(ctx, "intake: file ticket", "issue", x.Issue, "err", err)
	}
}

// Ingest admission (#348): the controller's half. The hook runner, the
// event and result types and the state decision live in
// pkg/orchestration/ingest/queue; this file claims pending items, stores a
// run's outcome and files the hold ticket, all store writes.

// ReleaseAnswered moves held items whose needs-human ticket is closed
// back to pending (#353). Admission only claims pending items; on the
// next claim admit reads the answer through askedHuman: done admits,
// any other resolution denies. Held is not pruned, so without this an
// answered item would stay held forever.
func (s *Service) ReleaseAnswered(ctx context.Context) error {
	held, err := ingest.InboxList(ctx, s.Store, store.InboxFilter{State: domain.InboxHeld, Limit: 200})
	if err != nil {
		return err
	}
	for _, it := range held {
		a, ok := s.AskedHuman(ctx, "admission/"+it.DeliveryID)
		if !ok || a.Decision == domain.GuardAskHuman {
			continue
		}
		if _, err := ingest.InboxRequeue(ctx, s.Store, it.ID, domain.InboxHeld, domain.InboxPending); err != nil {
			if errors.Is(err, domain.ErrConflict) {
				continue // moved or leased meanwhile
			}
			return err
		}
		s.Log.InfoContext(ctx, "inbox admission released", "delivery", it.DeliveryID, "ticket", a.Ticket, "answer", a.Decision)
	}
	return nil
}

// AdmitNext claims one pending item and admits it. false: none pending.
func (s *Service) AdmitNext(ctx context.Context) (bool, error) {
	cfg := s.Config()
	hooks := queue.Hooks(cfg)
	it, err := ingest.InboxClaim(ctx, s.Store, []string{domain.InboxPending}, queue.Holder, queue.Lease(hooks))
	if errors.Is(err, domain.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	_, answered := s.humanAnswer(ctx, it.DeliveryID)
	run := s.AdmissionRunner().Run(ctx, cfg.DefaultProject, hooks, it, answered)
	return true, s.finishAdmission(ctx, it, queue.Holder, run)
}

// humanAnswer is a human's closed answer to an earlier hold of delivery.
func (s *Service) humanAnswer(ctx context.Context, delivery string) (rpc.GuardResult, bool) {
	a, ok := s.AskedHuman(ctx, "admission/"+delivery)
	if !ok || a.Decision == domain.GuardAskHuman {
		return rpc.GuardResult{}, false
	}
	return a, true
}

// AdmissionRunner runs the in-process hooks in the controller's root.
func (s *Service) AdmissionRunner() queue.Runner {
	return queue.Runner{Dir: s.Root.Dir, After: s.Clock.After}
}

// finishAdmission stores a run's outcome for an item holder leases,
// filing the needs-human ticket for a hold. A human's closed answer to
// an earlier hold overrides the validating hooks.
func (s *Service) finishAdmission(ctx context.Context, it domain.InboxItem, holder string, run queue.Run) error {
	a, answered := s.humanAnswer(ctx, it.DeliveryID)
	state, admitted, results := queue.Settle(run, a, answered)
	if state == domain.InboxHeld {
		s.holdForHuman(ctx, "admission/"+it.DeliveryID, run.Event, strings.Join(run.Asks, "\n"))
	}
	raw, err := json.Marshal(results)
	if err != nil {
		return err
	}
	u := store.InboxUpdate{State: state, HookResults: raw}
	if state == domain.InboxAdmitted {
		u.Admitted = admitted
	}
	if _, err := ingest.InboxSetState(ctx, s.Store, it.ID, holder, u); err != nil {
		return err
	}
	if state == domain.InboxAdmitted {
		// Dispatch-only workers long-poll for admitted items (#679).
		s.Queue.Advance()
	}
	s.Log.InfoContext(ctx, "inbox admission", "delivery", it.DeliveryID, "state", state, "by", holder)
	return nil
}

// holdForHuman files one needs-human ticket per held delivery, like a
// refused intake (#288). Closing it done admits the item when it is
// next claimed; any other resolution denies it.
func (s *Service) holdForHuman(ctx context.Context, key string, ev queue.Event, reason string) {
	open, err := s.Store.List(ctx, store.Filter{MetaPack: HookMetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
	if err == nil && len(open) > 0 && open[0].Status != domain.StatusClosed {
		return
	}
	meta, err := json.Marshal(map[string]map[string]string{HookMetaPack: {"key": key}})
	if err != nil {
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "An admission hook asks a human about %s %s delivery %s", ev.Source, ev.Kind, ev.DeliveryID)
	if ev.RepoOrTeam != "" {
		fmt.Fprintf(&b, " in %s", ev.RepoOrTeam)
		if ev.Number != 0 {
			fmt.Fprintf(&b, "#%d", ev.Number)
		}
	}
	if ev.Actor != "" {
		fmt.Fprintf(&b, " by %s", ev.Actor)
	}
	fmt.Fprintf(&b, ".\n\nReason:\n%s\n\nQuestion: may this event reach an agent?\n", reason)
	b.WriteString("Close done to allow it, close with any other resolution to keep it out.")
	project := ev.Project
	if project == "" {
		project = s.Config().DefaultProject
	}
	prio := 1
	if _, err := store.Create(ctx, s.Store, "controller", store.NewTicket{
		Project: project, Kind: domain.KindTask, Title: "Admission held " + ev.Source + " delivery " + ev.DeliveryID,
		Body: b.String(), Priority: &prio, Labels: []string{triggers.NeedsHumanLabel, attention.QuestionLabel}, Meta: meta,
	}); err != nil {
		s.Log.WarnContext(ctx, "admission: file ticket", "delivery", ev.DeliveryID, "err", err)
	}
}

// HookMetaPack identifies the decision a human is asked to make.
const HookMetaPack = "hook"
