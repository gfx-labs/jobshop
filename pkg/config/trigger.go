package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/pack"
)

// Trigger creates a ticket from Ticket, or starts a workflow run from Run,
// while every condition in When holds and nothing it created is open.
type Trigger struct {
	Handler string         `yaml:"handler,omitempty"`
	Args    map[string]any `yaml:"args,omitempty"`
	// Enabled false keeps the trigger validated but not loaded (JOB-24).
	Enabled *bool          `yaml:"enabled,omitempty"`
	When    TriggerWhen    `yaml:"when"`
	Ticket  *TriggerTicket `yaml:"ticket"`
	Run     *TriggerRun    `yaml:"run"`
	// Cooldown is the minimum time after its last ticket closed before the
	// trigger fires again (Go duration).
	Cooldown Dur `yaml:"cooldown"`
	// CooldownMax lets the cooldown grow: each consecutive pass (a ticket
	// the trigger filed) after which nothing else in the store was
	// created or closed doubles it, up to this duration (Go duration, at
	// least cooldown, which it needs). Something created or closed by
	// anyone but the trigger resets it to cooldown. Not for scan triggers.
	CooldownMax Dur `yaml:"cooldown_max,omitempty"`
	// MaxRuns caps the runs a scan trigger starts per key (one finding);
	// after that the finding is left to the escalation of the last run.
	// Default 3. Scan triggers only.
	MaxRuns int `yaml:"max_runs"`
	// MaxOpen caps the open runs of a scan trigger across all keys, so a
	// backlog of findings is worked a few at a time (JOB-93). Default 3.
	// Scan triggers only.
	MaxOpen int `yaml:"max_open"`
	// On fires the trigger when an admitted ingest delivery matches one
	// entry (JOB-62), between ticks. When conditions still apply, and
	// dedup is the same as a poll's, so an event and a poll of the same
	// thing fire once. Event fields are the template var event.
	On []TriggerEvent `yaml:"on"`
	// Fallback is how often the trigger is polled (Go duration). Empty:
	// every tick, or DefaultTriggerFallback with on:. A trigger with on:
	// and no when conditions is never polled.
	Fallback Dur `yaml:"fallback"`
	// Command runs a host command instead of creating a ticket or run.
	Command *TriggerCommand `yaml:"command"`
}

// DefaultTriggerFallback is the poll interval of a trigger with on: and
// no fallback: a lost webhook only delays it.
const DefaultTriggerFallback = 10 * time.Minute

// TriggerEvent matches ingest deliveries from one source. Set exactly
// one of GitHub and Linear.
type TriggerEvent struct {
	Source string      `yaml:"source,omitempty"`
	Event  string      `yaml:"event,omitempty"`
	GitHub *EventMatch `yaml:"github"`
	Linear *EventMatch `yaml:"linear"`
}

// EventMatch lists fields a delivery must have; empty fields match any.
// Values compare case-insensitively. Workflow matches the workflow name
// or its file name without extension (ci for .github/workflows/ci.yml);
// Label matches any label on the delivery. Repo is owner/name on GitHub,
// the team key on Linear.
type EventMatch struct {
	Event      string `yaml:"event"`
	Action     string `yaml:"action"`
	Repo       string `yaml:"repo"`
	Branch     string `yaml:"branch"`
	Workflow   string `yaml:"workflow"`
	Conclusion string `yaml:"conclusion"`
	Label      string `yaml:"label"`
}

// EventVar is the template var holding a firing event's fields.
const EventVar = "event"

// EventFields are the keys of the event var.
var EventFields = []string{"source", "event", "action", "repo", "branch", "workflow", "conclusion", "head_sha", "pr", "label", "delivery"}

// TriggerCommand is the command action: sh -c Run in the root dir. Run
// is a template over check_output and event. Each fire is recorded as a
// message ticket that holds the trigger while the command runs; a
// failure keeps it open with the needs-human label, so the trigger stays
// held until a human closes it.
type TriggerCommand struct {
	Run     string `yaml:"run"`
	Timeout Dur    `yaml:"timeout"` // Go duration, default 1m
}

// Store scan signals, computed by the controller from the store and its
// own state. Any other signal name needs a check command.
const (
	SignalReadyUnclaimed  = "ready_unclaimed"  // ready ticket nobody claimed for After
	SignalPoolQuarantined = "pool_quarantined" // pool paused for crash-looping
	SignalStepIdle        = "step_idle"        // first unfinished step of a running run with no history or comment for After
	SignalSessionSilent   = "session_silent"   // session holding a ticket with no journal output for After
	SignalNeedsHuman      = "needs_human"      // needs_human run, or needs-human ticket, older than After
	SignalBlocked         = "blocked"          // open ticket labeled blocked, unchanged for After
	SignalResourceWait    = "resource_wait"    // open, unblocked ticket waiting on a full resource for After (#408)
	SignalIngestWorker    = "ingest_worker"    // ingest.workers external and no worker heartbeat for ingest.worker_missing (#443)
	SignalIngestBacklog   = "ingest_backlog"   // over ingest.backlog_max pending inbox items older than ingest.backlog_after (#443)
	// SignalIssueNoRun is a check signal whose subjects are GitHub issue
	// numbers; the controller drops issues that have an open run
	// (meta.github.issue), so the check only lists open work issues.
	SignalIssueNoRun = "issue_no_run"
	// SignalLinearIssueNoRun is computed by the controller from Linear
	// (#287): open issues of Team matching States and Labels, minus
	// SkipLabels, that no open run carries in meta.linear.issue.
	SignalLinearIssueNoRun = "linear_issue_no_run"
	// SignalAzDOIssueNoRun is computed by the controller from Azure DevOps
	// Boards: open work items of Project matching States, Labels,
	// WorkItemTypes, and AreaPath, minus SkipLabels, that no open run
	// carries in meta.issue.
	SignalAzDOIssueNoRun = "azdo_issue_no_run"
)

// DefaultLinearPoll is how often linear_issue_no_run reads Linear.
const DefaultLinearPoll = 5 * time.Minute

// DefaultAzDOPoll is how often azdo_issue_no_run reads Azure DevOps Boards.
const DefaultAzDOPoll = 5 * time.Minute

// StoreSignals lists the signals the controller computes itself.
var StoreSignals = []string{SignalReadyUnclaimed, SignalPoolQuarantined, SignalStepIdle, SignalSessionSilent, SignalNeedsHuman, SignalBlocked, SignalResourceWait, SignalIngestWorker, SignalIngestBacklog}

// Finding template vars, filled per finding when a scan trigger fires.
const (
	ScanSignalVar  = "signal"
	ScanSubjectVar = "subject"
	ScanDetailVar  = "detail"
)

// ScanSignal is one finding condition. A store signal (StoreSignals)
// uses After. Any other name runs Check (sh -c in the root dir): exit 0
// with one finding per stdout line, "<subject> <detail>"; the subject is
// the first word. Or it runs Script, a Starlark file.star:function called
// as fn(args) at most once per Poll, which returns a dict of subject to
// detail.
type ScanSignal struct {
	Signal string         `yaml:"signal"`
	After  Dur            `yaml:"after"` // Go duration threshold
	Check  string         `yaml:"check"`
	Script string         `yaml:"script,omitempty"`
	Args   map[string]any `yaml:"args,omitempty"`
	// Repo (owner/name) is the repo an issue_no_run check lists; only
	// runs whose meta.github.repo matches hide an issue (#183).
	Repo string `yaml:"repo"`
	// linear_issue_no_run and azdo_issue_no_run fields. Team is a Linear
	// team key; Project is an Azure DevOps scope ("org/project" or
	// "project"); empty turns the signal off so a pack can list it
	// unconditionally. States, Labels, SkipLabels and WorkItemTypes are
	// comma-separated names matched case-insensitively.
	Team          string `yaml:"team"`
	Project       string `yaml:"project,omitempty"`
	WorkItemTypes string `yaml:"work_item_types,omitempty"`
	AreaPath      string `yaml:"area_path,omitempty"`
	States        string `yaml:"states"`
	Labels        string `yaml:"labels"`
	SkipLabels    string `yaml:"skip_labels"`
	Poll          Dur    `yaml:"poll"`
	// Grace skips issues updated (moved to Todo, edited) within it (JOB-26).
	// Go duration; empty is off, so a fresh Todo issue starts at once. The
	// fire-time store recheck already covers a run the planner just started.
	Grace Dur `yaml:"grace"`
	// Start names a workflow (tracker linear, one issue var) the controller
	// starts itself for each finding, with key linear-<KEY>, instead of the
	// trigger's run (JOB-211). Empty: the trigger's run (a triage) takes it.
	Start string `yaml:"start,omitempty"`
}

// TriggerRun starts a workflow run, like `jobshop run start`. Vars and
// Key are templates; {{.check_output}} is the first line of the check's
// trimmed stdout. An open run with the same workflow and key dedups.
type TriggerRun struct {
	Workflow string            `yaml:"workflow"`
	Vars     map[string]string `yaml:"vars"`
	Key      string            `yaml:"key"`
	// KeyPrefix replaces "scan" in a scan trigger's run keys,
	// <prefix>:<signal>:<subject>, for triggers that do intake rather
	// than stuck-work checks (JOB-95). Scan triggers only, not with Key.
	KeyPrefix string `yaml:"key_prefix"`
}

// CheckOutputVar is the template var holding a trigger check's output.
const CheckOutputVar = "check_output"

// TriggerWhen holds the conditions; all set ones must hold. Count
// thresholds compare the number of tickets matching Pool, Kind and Label.
type TriggerWhen struct {
	Pool  string `yaml:"pool"`
	Kind  string `yaml:"kind"` // default task
	Label string `yaml:"label"`

	ReadyBelow      *int `yaml:"ready_below"`
	ReadyAbove      *int `yaml:"ready_above"`
	OpenBelow       *int `yaml:"open_below"`
	OpenAbove       *int `yaml:"open_above"`
	InProgressBelow *int `yaml:"in_progress_below"`
	InProgressAbove *int `yaml:"in_progress_above"`

	// Cron is a 5-field expression; the condition holds from each
	// scheduled time until the trigger fires for it.
	Cron     string `yaml:"cron"`
	Timezone string `yaml:"timezone"` // IANA name, default UTC

	// Check is a shell command (sh -c, run in the root dir) that holds
	// when it exits 0. Its trimmed stdout, if any, is a dedup key: the
	// trigger files at most one ticket per key, ever (e.g. a failing SHA).
	// It runs only after the store conditions hold.
	Check string `yaml:"check"`
	// CheckTimeout bounds one check run (Go duration, default 1m).
	CheckTimeout Dur `yaml:"check_timeout"`

	// Scan lists scan signals. Each finding (signal and subject) starts
	// its own run with key scan:<signal>:<subject> (run.key_prefix
	// replaces finding, JOB-95). A scan trigger has
	// no other condition and needs run:. check_timeout bounds its checks.
	Scan []ScanSignal `yaml:"scan"`

	// Learnings holds on open learnings recorded since the trigger last
	// fired (#273).
	Learnings *LearningsWhen `yaml:"learnings"`

	// Edits holds when a pending memory edit is due for the curator
	// gate (#274).
	Edits *EditsWhen `yaml:"edits"`
}

// EditsWhen holds when a merged curator edit saw Runs runs in its pools
// or Age passed since its merge (defaults 20 and 72h).
type EditsWhen struct {
	Runs int `yaml:"runs"`
	Age  Dur `yaml:"age"` // Go duration
}

// LearningsWhen holds when at least Min open learnings were recorded
// since the trigger last fired (or, never fired, since the controller
// started), or when Every passed since then and at least one was.
type LearningsWhen struct {
	Min   int `yaml:"min"`
	Every Dur `yaml:"every"` // Go duration; empty: threshold only
	// Filters (#524), all optional and ANDed: kind globs, scope globs
	// (global, repo:<owner/name>, pool:<name>) and source (agent or
	// controller). Min and Every count only matching learnings.
	Kinds  []string `yaml:"kinds,omitempty"`
	Scope  []string `yaml:"scope,omitempty"`
	Source string   `yaml:"source,omitempty"`
}

// HasConditions reports whether w has any condition a poll evaluates.
func (w TriggerWhen) HasConditions() bool {
	return w.Cron != "" || w.HasCounts() || w.Check != "" || w.Learnings != nil || w.Edits != nil || len(w.Scan) > 0
}

// HasCounts reports whether any count threshold is set.
func (w TriggerWhen) HasCounts() bool {
	for _, p := range []*int{w.ReadyBelow, w.ReadyAbove, w.OpenBelow, w.OpenAbove, w.InProgressBelow, w.InProgressAbove} {
		if p != nil {
			return true
		}
	}
	return false
}

// TriggerTicket is the template for created tickets.
type TriggerTicket struct {
	Project  string   `yaml:"project"` // default: the pool's project
	Pool     string   `yaml:"pool"`
	Title    string   `yaml:"title"`
	Body     string   `yaml:"body"`
	Priority *int     `yaml:"priority"`
	Labels   []string `yaml:"labels"`
}

func (c *Config) checkTrigger(name string, tr *Trigger) error {
	if !pack.NamePattern.MatchString(name) {
		return fmt.Errorf("name must match %s", pack.NamePattern)
	}
	w := tr.When
	if len(w.Scan) > 0 {
		return c.checkScanTrigger(tr)
	}
	if tr.MaxRuns != 0 {
		return errors.New("max_runs needs when.scan")
	}
	if tr.MaxOpen < 0 {
		return errors.New("max_open must not be negative")
	}
	if tr.MaxOpen != 0 && tr.Handler == "" {
		return errors.New("max_open needs when.scan")
	}
	if err := checkTriggerOn(tr); err != nil {
		return err
	}
	if len(tr.On) == 0 && !w.HasConditions() {
		return errors.New("when needs a cron, a count threshold, a check, learnings or edits")
	}
	if e := w.Edits; e != nil {
		if e.Runs < 0 {
			return errors.New("when: edits.runs must be >= 0")
		}
		if err := e.Age.check("when: edits.age"); err != nil {
			return err
		}
	}
	if l := w.Learnings; l != nil {
		if l.Min < 1 {
			return errors.New("when: learnings.min must be >= 1")
		}
		if err := l.Every.check("when: learnings.every"); err != nil {
			return err
		}
		for _, k := range l.Kinds {
			if err := domain.ValidKindPattern(k); err != nil {
				return fmt.Errorf("when: learnings.kinds: %w", err)
			}
		}
		if err := checkGlobs("when: learnings.scope", l.Scope, true); err != nil {
			return err
		}
		if l.Source != "" && l.Source != domain.LearningSourceAgent && l.Source != domain.LearningSourceController {
			return fmt.Errorf("when: learnings.source %q must be agent or controller", l.Source)
		}
	}
	if w.CheckTimeout != "" {
		if w.Check == "" {
			return errors.New("when: check_timeout needs check")
		}
		if err := w.CheckTimeout.check("when: check_timeout"); err != nil {
			return err
		}
	}
	if w.Pool != "" {
		if _, ok := c.Pools[w.Pool]; !ok {
			return fmt.Errorf("when: unknown pool %q", w.Pool)
		}
	}
	if w.Kind != "" && w.Kind != "task" && w.Kind != "message" {
		return fmt.Errorf("when: kind %q must be task or message", w.Kind)
	}
	for _, p := range []*int{w.ReadyBelow, w.ReadyAbove, w.OpenBelow, w.OpenAbove, w.InProgressBelow, w.InProgressAbove} {
		if p != nil && *p < 0 {
			return errors.New("when: thresholds must be >= 0")
		}
	}
	if w.Cron != "" {
		if _, err := cron.ParseStandard(w.Cron); err != nil {
			return fmt.Errorf("when: cron: %w", err)
		}
	}
	if w.Timezone != "" {
		if w.Cron == "" {
			return errors.New("when: timezone needs cron")
		}
		if _, err := time.LoadLocation(w.Timezone); err != nil {
			return fmt.Errorf("when: timezone: %w", err)
		}
	}
	if err := tr.Cooldown.checkNonNeg("cooldown"); err != nil {
		return err
	}
	if tr.CooldownMax != "" {
		if err := tr.CooldownMax.check("cooldown_max"); err != nil {
			return err
		}
		if base := tr.Cooldown.Or(0); base == 0 || tr.CooldownMax.Or(0) < base {
			return errors.New("cooldown_max needs a cooldown and must be at least as long")
		}
	}
	actions := 0
	for _, set := range []bool{tr.Ticket != nil, tr.Run != nil, tr.Command != nil, tr.Handler != ""} {
		if set {
			actions++
		}
	}
	if actions != 1 {
		return errors.New("set exactly one of ticket, run, command and handler")
	}
	if tr.Handler != "" {
		return nil
	}
	if tr.Run != nil {
		return c.checkTriggerRun(tr)
	}
	if cm := tr.Command; cm != nil {
		if strings.TrimSpace(cm.Run) == "" {
			return errors.New("command: run is required")
		}
		if err := cm.Timeout.check("command: timeout"); err != nil {
			return err
		}
		return checkTriggerTemplates(tr, map[string]string{"command.run": cm.Run})
	}
	t := tr.Ticket
	if t.Title == "" {
		return errors.New("ticket: title is required")
	}
	if t.Pool != "" {
		p, ok := c.Pools[t.Pool]
		if !ok {
			return fmt.Errorf("ticket: unknown pool %q", t.Pool)
		}
		if t.Project == "" {
			t.Project = p.Project
		}
	}
	if t.Project == "" {
		t.Project = c.DefaultProject
	}
	if _, ok := c.Projects[t.Project]; !ok {
		return fmt.Errorf("ticket: unknown project %q", t.Project)
	}
	return nil
}
