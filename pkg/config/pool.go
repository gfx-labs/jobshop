package config

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Agent is how to start an ACP agent process.
type Agent struct {
	Command string            `yaml:"command"`
	Args    []string          `yaml:"args"`
	Env     map[string]string `yaml:"env"`
	// Model, Effort and ConfigOptions are ACP session config options set
	// on every session of the agent (#304); see SessionOptions. They are
	// not part of the host spec, so changing them never respawns a host.
	Model         string            `yaml:"model"`
	Effort        string            `yaml:"effort"`
	ConfigOptions map[string]string `yaml:"config_options"`
	// Sandbox confines the agent (#262); pools add to it.
	Sandbox *Sandbox `yaml:"sandbox"`
	// Isolation runs the agent as a mapped user with cgroup limits (#388).
	Isolation *Isolation `yaml:"isolation"`
	// Credentials lists the agent's login files ("~/..."). For a pool with
	// isolation.user they are copied into the mapped user's home before
	// each spawn, since that user cannot read the controller's (JOB-19).
	Credentials []string `yaml:"credentials"`
}

// ACP session config option ids for the model and effort shorthands.
const (
	OptionModel  = "model"
	OptionEffort = "reasoning_effort"
)

// Options merges extra with the model and effort shorthands.
func Options(model, effort string, extra map[string]string) map[string]string {
	out := map[string]string{}
	maps.Copy(out, extra)
	if model != "" {
		out[OptionModel] = model
	}
	if effort != "" {
		out[OptionEffort] = effort
	}
	return out
}

// SessionOptions is the ACP config options a session of pool running
// agent gets: the agent's, overridden per id by the pool's. Values are
// passed to the agent as given (any jcode route), not validated.
func (c *Config) SessionOptions(pool, agent string) map[string]string {
	out := map[string]string{}
	if a, ok := c.Agents[agent]; ok {
		maps.Copy(out, Options(a.Model, a.Effort, a.ConfigOptions))
	}
	if p, ok := c.Pools[pool]; ok {
		maps.Copy(out, Options(p.Model, p.Effort, p.ConfigOptions))
	}
	return out
}

// PoolChat is Pool.Type for chat pools.
const PoolChat = "chat"

// PoolAdminMethods are the admin-socket methods a pool's sessions may be
// granted with Pool.Admin. Ticket mutation and session lifecycle methods
// that act on other work (reopen, session new/send/reap, shutdown) are not
// grantable.
var PoolAdminMethods = []string{"config-reload", "config-show", "session-list", "session-restart", "drain", "trigger-list", "pool-list", "pool-unquarantine", "pool-scale", "session-cordon", "session-config", "session-rename", "session-close", "report-incidents", "attention", "attention-answer", "desk-command", "activity", "handoff", "ticket-release", "ticket-undefer", "decision-resolve", "question-answer", "session-journal", "journal-search", "memory-write"}

// Allows reports whether the pool's sessions may call admin method m.
func (p Pool) Allows(m string) bool { return slices.Contains(p.Admin, m) }

// Chat reports whether p is a chat pool.
func (p Pool) Chat() bool { return p.Type == PoolChat }

// AttachRW is Pool.Attach for pools whose sessions accept
// `session attach --rw`.
const AttachRW = "rw"

// Pool.Interrupt values (JOB-206): whether an interrupt message cancels
// a running turn of the pool's sessions.
const (
	// InterruptAllow (default) cancels the turn and delivers at once.
	InterruptAllow = "allow"
	// InterruptQueue accepts interrupt messages but delivers them after
	// the turn, like any other message.
	InterruptQueue = "queue"
	// InterruptRefuse rejects interrupt sends to the pool; one the
	// controller files itself is delivered after the turn.
	InterruptRefuse = "refuse"
)

// CancelsTurn reports whether an interrupt message cancels a running
// turn of the pool's sessions.
func (p Pool) CancelsTurn() bool { return p.Interrupt == "" || p.Interrupt == InterruptAllow }

// RefusesInterrupt reports whether interrupt sends to the pool fail.
func (p Pool) RefusesInterrupt() bool { return p.Interrupt == InterruptRefuse }

// Pool is a queue of work in one project served by sessions of one agent.
type Pool struct {
	// Enabled false keeps the pool validated but not loaded (JOB-24).
	Enabled *bool  `yaml:"enabled,omitempty"`
	Project string `yaml:"project"`
	Agent   string `yaml:"agent"`
	// Type is "" for a ticket pool or "chat". Chat pool sessions claim no
	// tickets; they are started by session.send for a key and answer
	// messages only.
	Type string `yaml:"type"`
	// Attach "rw" lets `session attach --rw` send messages to the pool's
	// sessions. Default "" (read-only attach).
	Attach string `yaml:"attach"`
	// Interrupt decides what an interrupt message does to a running turn
	// (JOB-206): "allow" (default) cancels it and delivers, "queue"
	// delivers after the turn, "refuse" rejects interrupt sends.
	Interrupt string `yaml:"interrupt"`
	// MaxSessions caps concurrent sessions. 0 means the pool never starts
	// sessions on its own (manual sessions only).
	MaxSessions int `yaml:"max_sessions"`
	// MinSessions are kept open with no ready work (a warm pool, #281).
	// Default 0. Must be <= max_sessions.
	MinSessions int `yaml:"min_sessions"`
	// MaxTickets makes a ticket-pool session single use (JOB-189): it ends
	// after it has closed this many tickets, and while its ticket is parked
	// on a wait it is suspended and takes no slot. 0 (default) is unlimited:
	// a session keeps claiming tickets in one conversation. Not for chat
	// pools.
	MaxTickets int `yaml:"max_tickets"`
	// ScaleDownAfter is how long demand must stay below the open count
	// before surplus sessions are cordoned (Go duration). Default 10m.
	ScaleDownAfter string `yaml:"scale_down_after"`
	// Priority orders pools when limits.max_sessions caps the host: lower
	// gets its sessions first. Default 0.
	Priority int `yaml:"priority"`
	// Dir is the working directory for agents. With Repo set, each session
	// instead gets its own git worktree of Repo under its session directory.
	Dir  string `yaml:"dir"`
	Repo string `yaml:"repo"`
	// Repos keys the pool by GitHub repo (JOB-207): owner/name to the
	// checkout (and ref) sessions for that repo take worktrees of. A
	// ticket whose meta.github.repo is a key is worked only by a session
	// started for that key; every other ticket by a session of Repo.
	// Lets one pool serve several pack instances (packs entry
	// pools_from). Needs Repo.
	Repos map[string]PoolRepo `yaml:"repos"`
	// Ref is the commit-ish new worktrees start from. Default HEAD.
	Ref string `yaml:"ref"`
	// Prompt is prepended to every ticket prompt (pool instructions).
	Prompt string `yaml:"prompt"`
	// PromptFile is read into Prompt at load time, relative to the file
	// that declares it. Setting both is an error.
	PromptFile string `yaml:"prompt_file"`
	// IdleTimeout ends a session that found no work for this long. Default
	// 5m, or 1h for chat pools (a message resets it).
	IdleTimeout string `yaml:"idle_timeout"`
	// TurnTimeout cancels a single agent turn. Default 2h.
	TurnTimeout string `yaml:"turn_timeout"`
	// Admin lists admin methods (PoolAdminMethods) this pool's session
	// sockets may call, e.g. [config-reload, session-list] for an
	// operator chat pool. Default none.
	Admin []string `yaml:"admin"`
	// DisplayName labels the pool's new sessions in lists (#626). Not
	// unique; a session may rename itself. Default: pool and ticket title.
	DisplayName string `yaml:"display_name"`
	// Identities the pool's sessions may act as, on top of their
	// project's (#200). Lets a pack name the identity it needs.
	Identities []string `yaml:"identities"`
	// Model, Effort and ConfigOptions override the agent's per option id
	// (#304). A reload applies a change to live sessions between turns.
	Model         string            `yaml:"model"`
	Effort        string            `yaml:"effort"`
	ConfigOptions map[string]string `yaml:"config_options"`
	// Sandbox overrides and adds to the agent's sandbox (#262).
	Sandbox *Sandbox `yaml:"sandbox"`
	// Isolation overrides the agent's user and limits (#388).
	Isolation *Isolation `yaml:"isolation"`
	// Labels group pools in lists and filters (JOB-81). Cosmetic: they do
	// not affect scheduling. A pool a packs entry declares also gets
	// instance:<name> and pack:<pack> (see addInstanceLabels). A host's
	// labels add to the pack's.
	Labels []string `yaml:"labels"`
}

// PoolRepo is one keyed repo of a pool (JOB-207): the checkout its
// sessions take worktrees of, and the commit-ish they start from
// (default: the pool's ref).
type PoolRepo struct {
	Checkout string `yaml:"checkout"`
	Ref      string `yaml:"ref"`
}

// checkRepos validates Repos: owner/name keys, nonblank checkouts, and a
// default Repo for tickets with no keyed repo.
func (p Pool) checkRepos() error {
	if len(p.Repos) == 0 {
		return nil
	}
	if p.Repo == "" {
		return errors.New("repos needs repo, the checkout for tickets of any other repo")
	}
	if p.Chat() {
		return errors.New("repos does not apply to chat pools")
	}
	seen := map[string]string{}
	for _, k := range p.RepoKeys() {
		if !RepoPattern.MatchString(k) {
			return fmt.Errorf("repos: key %q must be owner/name", k)
		}
		if strings.TrimSpace(p.Repos[k].Checkout) == "" {
			return fmt.Errorf("repos: %s: checkout is required", k)
		}
		low := strings.ToLower(k)
		if other, dup := seen[low]; dup {
			return fmt.Errorf("repos: %s and %s differ only in case", other, k)
		}
		seen[low] = k
	}
	return nil
}

// RepoKeys are the pool's keyed repos, sorted.
func (p Pool) RepoKeys() []string { return slices.Sorted(maps.Keys(p.Repos)) }

// RepoKey is the Repos key matching repo (GitHub names are not case
// sensitive), or "" when the pool has none: such a ticket goes to the
// pool's default sessions.
func (p Pool) RepoKey(repo string) string {
	if repo == "" {
		return ""
	}
	if _, ok := p.Repos[repo]; ok {
		return repo
	}
	for k := range p.Repos {
		if strings.EqualFold(k, repo) {
			return k
		}
	}
	return ""
}

// Checkout is the git checkout and ref a session keyed by key works
// from: its Repos entry, or Repo and Ref for the default key "" and for
// a key the pool no longer has.
func (p Pool) Checkout(key string) (repo, ref string) {
	if r, ok := p.Repos[key]; ok && key != "" {
		return r.Checkout, cmp.Or(r.Ref, p.Ref)
	}
	return p.Repo, p.Ref
}

// checkLabelRules validates defaults.sandbox_by_label and
// defaults.isolation_by_label (JOB-83): labels are required (a rule with
// none is a default), and each rule's fields follow the rules of its
// level.
func (d Defaults) checkLabelRules(c *Config) error {
	for i, r := range d.SandboxByLabel {
		if err := checkRuleLabels(r.Labels); err != nil {
			return fmt.Errorf("%s: defaults.sandbox_by_label[%d]: %w", FileName, i, err)
		}
		if err := r.check(c.SandboxProfiles); err != nil {
			return fmt.Errorf("%s: defaults.sandbox_by_label[%d]: %w", FileName, i, err)
		}
	}
	for i, r := range d.IsolationByLabel {
		if err := checkRuleLabels(r.Labels); err != nil {
			return fmt.Errorf("%s: defaults.isolation_by_label[%d]: %w", FileName, i, err)
		}
		if err := r.check(c.IsolationProfiles); err != nil {
			return fmt.Errorf("%s: defaults.isolation_by_label[%d]: %w", FileName, i, err)
		}
	}
	return nil
}

func checkRuleLabels(labels []string) error {
	if len(labels) == 0 {
		return fmt.Errorf("labels is required: a rule with none would match every pool, set it under defaults instead")
	}
	return checkLabels(labels)
}

// checkSandboxes checks what only the merged config shows, after pack
// instance labels are added: the merged overlay, and sandboxes with no
// system mounts. A label rule that matches no pool is a warning: a typo
// in a label silently drops the profile otherwise.
func (c *Config) checkSandboxes() error {
	src := func(name string) string {
		if s := c.Sources["pools."+name]; len(s) > 0 {
			return strings.Join(s, ", ")
		}
		return FileName
	}
	for _, name := range slices.Sorted(maps.Keys(c.Pools)) {
		sb := c.SandboxFor(name)
		if err := checkMergedOverlay(sb); err != nil {
			return fmt.Errorf("%s: pool %s: %w", src(name), name, err)
		}
		// Without system mounts a sandboxed agent cannot exec (#625): the
		// paths moved from code to config, so say so instead of a bare
		// spawn failure.
		if sb.Backend != "" && len(sb.RO) == 0 && len(c.SharedTools) == 0 {
			c.Warnings = append(c.Warnings, fmt.Sprintf("%s: pool %s: sandboxed with no ro mounts; set sandbox ro or a sandbox profile with the host's system paths (#625)", src(name), name))
		}
	}
	matches := func(labels []string) bool {
		for _, p := range c.Pools {
			if p.HasLabels(labels) {
				return true
			}
		}
		return false
	}
	for i, r := range c.Defaults.SandboxByLabel {
		if !matches(r.Labels) {
			c.Warnings = append(c.Warnings, fmt.Sprintf("%s: defaults.sandbox_by_label[%d]: no pool has labels %v, the rule applies to nothing", FileName, i, r.Labels))
		}
	}
	for i, r := range c.Defaults.IsolationByLabel {
		if !matches(r.Labels) {
			c.Warnings = append(c.Warnings, fmt.Sprintf("%s: defaults.isolation_by_label[%d]: no pool has labels %v, the rule applies to nothing", FileName, i, r.Labels))
		}
	}
	return nil
}
