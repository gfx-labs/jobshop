package triggers

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Action starts a run with trigger metadata or files a ticket. For a
// command the ticket is its dedup record and must exist before execution.
type Action struct {
	Run     *rpc.RunStartParams
	Meta    map[string]string
	Ticket  store.NewTicket
	Command *Command
}

// Command is a rendered trigger command, not a check.
type Command struct {
	Script  string
	Timeout time.Duration
}

// PlanEvent renders a matching delivery or poll (nil event) without firing it.
func PlanEvent(cfg *config.Config, name string, tr config.Trigger, key string, ev Event) (Action, error) {
	m := map[string]string{"name": name}
	if key != "" {
		// Prefixed with the trigger name so keys of different triggers
		// do not collide in the meta filter.
		m["key"] = name + "/" + key
	}
	out, _, _ := strings.Cut(key, "\n")
	tv := map[string]any{config.CheckOutputVar: strings.TrimSpace(out), config.EventVar: ev.Vars()}
	if r := tr.Run; r != nil {
		vars, err := triggerRunVars(r, tv)
		if err != nil {
			return Action{}, err
		}
		runKey, err := r.Fill(r.Key, tv)
		if err != nil {
			return Action{}, fmt.Errorf("run key: %w", err)
		}
		return Action{Run: &rpc.RunStartParams{Workflow: r.Workflow, Vars: vars, Key: runKey}, Meta: m}, nil
	}
	meta, err := json.Marshal(map[string]map[string]string{Pack: m})
	if err != nil {
		return Action{}, err
	}
	if tr.Command != nil {
		return planCommand(cfg, name, tr, meta, tv)
	}
	tt := *tr.Ticket
	if key != "" {
		tt.Body = strings.TrimSpace(tt.Body + "\n\nCheck output: " + key)
	}
	return Action{Ticket: store.NewTicket{
		Project: tt.Project, Kind: domain.KindTask, Title: tt.Title, Body: tt.Body,
		Priority: tt.Priority, Pool: tt.Pool, Labels: tt.Labels, Meta: meta,
	}}, nil
}

func triggerRunVars(r *config.TriggerRun, tv map[string]any) (map[string]string, error) {
	vars := make(map[string]string, len(r.Vars))
	for k, v := range r.Vars {
		s, err := r.Fill(v, tv)
		if err != nil {
			return nil, fmt.Errorf("run var %s: %w", k, err)
		}
		vars[k] = s
	}
	return vars, nil
}

// PlanFinding keeps the cooldown key separate from the workflow's dedup
// key. Only regular scan runs look up a title, after the key is known.
func PlanFinding(cfg *config.Config, name string, tr config.Trigger, s Finding, title func(workflow, key string) (string, error)) (rpc.RunStartParams, map[string]string, error) {
	var err error
	key := s.KeyWith(tr.ScanKeyPrefix())
	m := map[string]string{"name": name, "key": name + "/" + key}
	if workflow := tr.ScanStart(s.Signal); workflow != "" {
		// The scan checked eligibility. startRun still runs intake hooks.
		// Dedup by the planner's key, but track cooldown by finding (JOB-211).
		w, ok := cfg.Workflows[workflow]
		if !ok {
			return rpc.RunStartParams{}, nil, fmt.Errorf("start: unknown workflow %q", workflow)
		}
		var issue, runKey string
		if w.Tracker == config.TrackerAzDO {
			issue = strings.TrimPrefix(strings.TrimSpace(s.Subject), "#")
			runKey = "azdo-" + issue
		} else {
			issue = strings.ToUpper(s.Subject)
			runKey = "linear-" + issue
		}
		p := rpc.RunStartParams{Workflow: workflow, Vars: map[string]string{w.Issue: issue}, Key: runKey}
		m[FindingMetaKey] = s.ID()
		return p, m, nil
	}
	tv := map[string]any{config.ScanSignalVar: s.Signal, config.ScanSubjectVar: s.Subject, config.ScanDetailVar: s.Detail}
	p := rpc.RunStartParams{Workflow: tr.Run.Workflow, Key: key}
	if tr.Run.Key != "" {
		if p.Key, err = tr.Run.Fill(tr.Run.Key, tv); err != nil {
			return rpc.RunStartParams{}, nil, fmt.Errorf("run key: %w", err)
		}
	}
	// A finding about an issue titles its run with the issue's (JOB-133).
	if p.Title, err = title(p.Workflow, p.Key); err != nil {
		return rpc.RunStartParams{}, nil, err
	}
	if p.Vars, err = triggerRunVars(tr.Run, tv); err != nil {
		return rpc.RunStartParams{}, nil, err
	}
	if tr.Run.Key == "" {
		// The #704 hold covers runs keyed on the finding. A run with its
		// own key (pr-<n>, JOB-33) never took part: leave it out.
		m[FindingMetaKey] = s.ID()
	}
	return p, m, nil
}

// commandLabel marks the record of a trigger command run.
const commandLabel = "trigger-command"

func planCommand(cfg *config.Config, name string, tr config.Trigger, meta json.RawMessage, tv map[string]any) (Action, error) {
	cm := tr.Command
	script, err := config.Fill(cm.Run, tv)
	if err != nil {
		return Action{}, fmt.Errorf("command: %w", err)
	}
	fields, err := json.Marshal(domain.MessageFields{To: question.To, From: "controller"})
	if err != nil {
		return Action{}, err
	}
	// A root with several projects has no default; the record only needs
	// one to live in.
	project := cfg.DefaultProject
	if projects := slices.Sorted(maps.Keys(cfg.Projects)); project == "" && len(projects) > 0 {
		project = projects[0]
	}
	if project == "" {
		return Action{}, errors.New("command: no project to record the run in")
	}
	record := store.NewTicket{
		Project: project, Kind: domain.KindMessage, Title: "Trigger " + name + ": command",
		Body: "```\n" + script + "\n```\n", Labels: []string{commandLabel}, Meta: meta, Fields: fields,
	}
	return Action{Ticket: record, Command: &Command{Script: script, Timeout: config.Duration(cm.Timeout, time.Minute)}}, nil
}
