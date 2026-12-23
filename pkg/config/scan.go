package config

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/pack"
)

// DefaultScanMaxRuns is a scan trigger's max_runs when unset.
const DefaultScanMaxRuns = 3

// DefaultScanMaxOpen is a scan trigger's max_open when unset.
const DefaultScanMaxOpen = 3

// ScanVars are the template vars a scan trigger's run vars may use.
var ScanVars = []string{ScanSignalVar, ScanSubjectVar, ScanDetailVar}

// checkScanTrigger validates a when.scan trigger (#143). It has no other
// condition, starts a run, and its run vars and key may only use the
// scan vars. An empty key is <key_prefix>:<signal>:<subject>, key_prefix
// defaulting to finding (JOB-95); a set one (JOB-33, pr-<n>) lets the run
// dedup with runs started by hand for the subject.
// With on:, a check may use {{.event.<field>}} (JOB-72).
func (c *Config) checkScanTrigger(tr *Trigger) error {
	w := tr.When
	if w.Cron != "" || w.HasCounts() || w.Check != "" || w.Pool != "" || w.Kind != "" || w.Label != "" {
		return errors.New("when: finding takes no other condition")
	}
	if err := checkTriggerOn(tr); err != nil {
		return err
	}
	if err := w.CheckTimeout.check("when: check_timeout"); err != nil {
		return err
	}
	seen := map[string]bool{}
	for i, s := range w.Scan {
		if !pack.NamePattern.MatchString(s.Signal) {
			return fmt.Errorf("when.scan[%d]: signal must match %s", i, pack.NamePattern)
		}
		if seen[s.Signal] {
			return fmt.Errorf("when.scan: signal %s listed twice", s.Signal)
		}
		seen[s.Signal] = true
		if s.Signal == SignalLinearIssueNoRun {
			if err := checkLinearSignal(s); err != nil {
				return err
			}
			if err := c.checkLinearStart(tr, s); err != nil {
				return err
			}
			continue
		}
		if s.Signal == SignalAzDOIssueNoRun {
			if err := checkAzDOSignal(s); err != nil {
				return err
			}
			if err := c.checkAzDOStart(tr, s); err != nil {
				return err
			}
			continue
		}
		if s.Team != "" || s.Project != "" || s.WorkItemTypes != "" || s.AreaPath != "" || s.States != "" || s.Labels != "" || s.SkipLabels != "" {
			return fmt.Errorf("when.scan: team, project, work_item_types, area_path, states, labels and skip_labels are only for %s or %s", SignalLinearIssueNoRun, SignalAzDOIssueNoRun)
		}
		builtin := slices.Contains(StoreSignals, s.Signal)
		switch {
		case builtin && (s.Check != "" || s.Script != ""):
			return fmt.Errorf("when.scan: %s is a store signal and takes no check or script", s.Signal)
		case !builtin && (s.Check == "") == (s.Script == ""):
			return fmt.Errorf("when.scan: %s is not a store signal %v and needs a check or a script", s.Signal, StoreSignals)
		case s.Script == "" && (s.Poll != "" || len(s.Args) > 0):
			return fmt.Errorf("when.scan: %s: poll and args are for script signals and %s", s.Signal, SignalLinearIssueNoRun)
		}
		if err := s.Poll.check("when.scan: " + s.Signal + " poll"); err != nil {
			return err
		}
		if len(tr.On) > 0 && s.Check != "" {
			if err := checkSignalCheckTemplate(s); err != nil {
				return err
			}
		}
		switch {
		case s.Signal == SignalIssueNoRun && !RepoPattern.MatchString(s.Repo):
			return fmt.Errorf("when.scan: %s needs repo (owner/name), got %q", s.Signal, s.Repo)
		case s.Signal != SignalIssueNoRun && s.Repo != "":
			return fmt.Errorf("when.scan: repo is only for %s", SignalIssueNoRun)
		}
		if s.After != "" {
			if err := s.After.checkNonNeg("when.scan: " + s.Signal + " after"); err != nil {
				return err
			}
		} else if builtin && s.Signal != SignalPoolQuarantined {
			return fmt.Errorf("when.scan: %s needs after", s.Signal)
		}
	}
	if err := tr.Cooldown.checkNonNeg("cooldown"); err != nil {
		return err
	}
	if tr.CooldownMax != "" {
		return errors.New("cooldown_max is not for scan triggers")
	}
	if tr.MaxRuns < 0 {
		return errors.New("max_runs must be >= 0")
	}
	if tr.MaxOpen < 0 {
		return errors.New("max_open must be >= 0")
	}
	if tr.Handler != "" {
		// The handler gets each finding as an event and returns its own
		// actions; args.workflow names the workflow whose tickets it skips.
		if tr.Ticket != nil || tr.Run != nil || tr.Command != nil {
			return errors.New("a scan trigger with handler takes no run, ticket or command")
		}
		if w, ok := tr.Args["workflow"]; ok {
			name, isString := w.(string)
			if _, known := c.Workflows[name]; !isString || !known {
				return fmt.Errorf("args.workflow: unknown workflow %v", w)
			}
		}
		return nil
	}
	if tr.Ticket != nil || tr.Run == nil {
		return errors.New("a scan trigger needs run and no ticket")
	}
	r := tr.Run
	if r.KeyPrefix != "" {
		if !pack.NamePattern.MatchString(r.KeyPrefix) {
			return fmt.Errorf("run: key_prefix must match %s", pack.NamePattern)
		}
		if r.Key != "" {
			return errors.New("run: set key or key_prefix, not both")
		}
	}
	fields, err := c.runTemplates(r)
	if err != nil {
		return err
	}
	for k, v := range fields {
		if err := checkAllowedVars("run: "+k, v, ScanVars); err != nil {
			return err
		}
	}
	return nil
}

// checkSignalCheckTemplate checks that the check of a scan signal on a
// trigger with on: references only {{.event.<field>}}: it is rendered
// when the signal runs. Without on: it is run as written.
func checkSignalCheckTemplate(s ScanSignal) error {
	where := fmt.Sprintf("when.scan: %s check", s.Signal)
	return checkTemplateVars(where, s.Check, func(v string) error {
		if v != EventVar {
			return fmt.Errorf("%s uses %s; only %s is available", where, pack.Placeholder(v), pack.Placeholder(EventVar+".<field>"))
		}
		return nil
	})
}

// checkLinearSignal validates a linear_issue_no_run entry: the controller
// reads Linear itself, so it takes no check, repo or after.
func checkLinearSignal(s ScanSignal) error {
	if s.Script != "" || len(s.Args) > 0 {
		return fmt.Errorf("when.scan: %s takes no script or args", s.Signal)
	}
	if s.Check != "" || s.Repo != "" || s.After != "" || s.Project != "" || s.WorkItemTypes != "" || s.AreaPath != "" {
		return fmt.Errorf("when.scan: %s takes team, states, labels, skip_labels, poll and grace, not check, repo, after or azdo fields", s.Signal)
	}
	if s.Team != "" && !linearTeamPattern.MatchString(s.Team) {
		return fmt.Errorf("when.scan: %s team %q is not a Linear team key like ENG", s.Signal, s.Team)
	}
	return cmp.Or(s.Poll.check("when.scan: "+s.Signal+" poll"), s.Grace.checkNonNeg("when.scan: "+s.Signal+" grace"))
}

var linearTeamPattern = regexp.MustCompile(`^[A-Z][A-Z0-9]*$`)

// checkLinearStart validates start of a linear_issue_no_run entry: a
// workflow of a Linear issue the controller can start from the key alone.
func (c *Config) checkLinearStart(tr *Trigger, s ScanSignal) error {
	if s.Start == "" {
		return nil
	}
	if tr.Handler != "" {
		return fmt.Errorf("when.scan: %s start is for a trigger with run, not handler", s.Signal)
	}
	wf, ok := c.Workflows[s.Start]
	if !ok {
		return fmt.Errorf("when.scan: %s start: unknown workflow %q", s.Signal, s.Start)
	}
	if wf.Tracker != TrackerLinear || wf.Issue == "" || wf.PR != "" {
		return fmt.Errorf("when.scan: %s start: workflow %s must have tracker linear and an issue var", s.Signal, s.Start)
	}
	for _, k := range wf.Vars {
		if _, packed := wf.PackVars[k]; k != wf.Issue && !packed {
			return fmt.Errorf("when.scan: %s start: workflow %s needs var %s besides the issue", s.Signal, s.Start, k)
		}
	}
	return nil
}

// checkAzDOSignal validates an azdo_issue_no_run entry.
func checkAzDOSignal(s ScanSignal) error {
	if s.Script != "" || len(s.Args) > 0 {
		return fmt.Errorf("when.scan: %s takes no script or args", s.Signal)
	}
	if s.Check != "" || s.Repo != "" || s.After != "" || s.Team != "" {
		return fmt.Errorf("when.scan: %s takes project, states, labels, skip_labels, work_item_types, area_path, poll and grace, not check, repo, after or team", s.Signal)
	}
	return cmp.Or(s.Poll.check("when.scan: "+s.Signal+" poll"), s.Grace.checkNonNeg("when.scan: "+s.Signal+" grace"))
}

// checkAzDOStart validates start of an azdo_issue_no_run entry: a workflow
// of an Azure DevOps work item the controller can start from its id alone.
func (c *Config) checkAzDOStart(tr *Trigger, s ScanSignal) error {
	if s.Start == "" {
		return nil
	}
	if tr.Handler != "" {
		return fmt.Errorf("when.scan: %s start is for a trigger with run, not handler", s.Signal)
	}
	wf, ok := c.Workflows[s.Start]
	if !ok {
		return fmt.Errorf("when.scan: %s start: unknown workflow %q", s.Signal, s.Start)
	}
	if wf.Tracker != TrackerAzDO || wf.Issue == "" || wf.PR != "" {
		return fmt.Errorf("when.scan: %s start: workflow %s must have tracker azdo and an issue var", s.Signal, s.Start)
	}
	for _, k := range wf.Vars {
		if _, packed := wf.PackVars[k]; k != wf.Issue && !packed {
			return fmt.Errorf("when.scan: %s start: workflow %s needs var %s besides the issue", s.Signal, s.Start, k)
		}
	}
	return nil
}

// ScanStart is the workflow a scan trigger starts directly for findings
// of signal (linear_issue_no_run or azdo_issue_no_run start), "" when the
// trigger's run does.
func (tr Trigger) ScanStart(signal string) string {
	for _, s := range tr.When.Scan {
		if s.Signal == signal && (signal == SignalLinearIssueNoRun || signal == SignalAzDOIssueNoRun) {
			return s.Start
		}
	}
	return ""
}

// SplitList splits a comma-separated var into trimmed, non-empty names.
func SplitList(s string) []string {
	var out []string
	for f := range strings.SplitSeq(s, ",") {
		if f = strings.TrimSpace(f); f != "" {
			out = append(out, f)
		}
	}
	return out
}

// DefaultScanKeyPrefix starts a scan run's key when run.key_prefix is
// unset.
const DefaultScanKeyPrefix = "scan"

// ScanKeyPrefix is tr.Run.KeyPrefix or the default.
func (tr Trigger) ScanKeyPrefix() string {
	if tr.Run != nil && tr.Run.KeyPrefix != "" {
		return tr.Run.KeyPrefix
	}
	return DefaultScanKeyPrefix
}

// ScanMaxRuns is tr.MaxRuns or the default.
func (tr Trigger) ScanMaxRuns() int {
	if tr.MaxRuns > 0 {
		return tr.MaxRuns
	}
	return DefaultScanMaxRuns
}

// ScanMaxOpen is tr.MaxOpen or the default.
func (tr Trigger) ScanMaxOpen() int {
	if tr.MaxOpen > 0 {
		return tr.MaxOpen
	}
	return DefaultScanMaxOpen
}

// ScanWorkflow is the workflow a scan trigger starts, whose own runs and
// steps it does not watch: run.workflow, or a handler's args.workflow.
func (tr Trigger) ScanWorkflow() string {
	if tr.Run != nil {
		return tr.Run.Workflow
	}
	w, _ := tr.Args["workflow"].(string)
	return w
}
