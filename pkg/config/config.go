// Package config loads jobshop.yaml and locates the Jobshop root directory.
package config

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/pack"
)

// Config is the resolved service and work configuration.
type Config struct {
	// HookDigests are populated by the controller when it compiles a live snapshot.
	HookDigests map[string]string `yaml:"-" json:"-"`
	// HookRunPins are the run pins of callback workflows, by workflow name,
	// populated with HookDigests (see hooks.RunPin).
	HookRunPins map[string]string `yaml:"-" json:"-"`
	// Pack names the root work-definition file, relative to jobshop.yaml.
	Pack string `yaml:"pack,omitempty"`
	// Automation grants host capabilities to trusted Starlark hooks.
	Automation Automation `yaml:"automation,omitempty"`
	// Jev configures the optional model-decision hook capability.
	Jev Jev `yaml:"jev,omitempty"`
	// DefaultProject is used when a request names no project.
	DefaultProject string             `yaml:"default_project"`
	Projects       map[string]Project `yaml:"projects"`
	// IDs picks the ticket id generator (JOB-57); a project's ids block
	// overrides it. Default sonyflake.
	IDs ids.Spec `yaml:"ids"`
	// Lease is the claim lease (Go duration). Default 30m.
	Lease     Dur                 `yaml:"lease"`
	Agents    map[string]Agent    `yaml:"agents"`
	Pools     map[string]Pool     `yaml:"pools"`
	Triggers  map[string]Trigger  `yaml:"triggers"`
	Workflows map[string]Workflow `yaml:"workflows"`
	// Escalation is the escalation chat for workflows without an
	// escalate block and for pool quarantines (#379). Absent: no chat.
	Escalation *EscalationChat `yaml:"escalation"`
	// PromptRules add operator guidance to matching sessions' prompts
	// (#205): packs' rules in pack order, then this file's.
	PromptRules []PromptRule `yaml:"prompt_rules"`
	Telemetry   Telemetry    `yaml:"telemetry"`
	// Limits are host-wide caps across pools (#281).
	Limits Limits `yaml:"limits"`
	// Resources are named slots steps hold while in progress (#400).
	Resources map[string]Resource `yaml:"resources"`
	// Ingest configures the ingest inbox (#321).
	Ingest Ingest `yaml:"ingest"`
	// WriteKeys configures the local idempotency key cache (#415).
	WriteKeys WriteKeys `yaml:"write_keys"`
	// Redact configures secret scanning (#578). Host-only.
	Redact Redact `yaml:"redact"`
	// Reload configures watch-and-reload of this file and its packs (#533).
	Reload ReloadConfig `yaml:"reload"`
	// Artifacts configures delivered artifacts' attachments (#508).
	Artifacts Artifacts `yaml:"artifacts"`
	// Journal configures journal shipping and search (#530).
	Journal Journal `yaml:"journal"`
	// Sessions configures what stays of closed session directories (#1324).
	Sessions Sessions `yaml:"sessions"`
	// Store selects the ticket store backend (#493).
	Store Store `yaml:"store"`
	// Defaults hold settings agents and pools inherit (#262).
	Defaults Defaults `yaml:"defaults"`
	// SharedTools are dirs mounted read-only into every sandboxed
	// session (#262).
	SharedTools []string `yaml:"shared_tools"`
	// SandboxProfiles are named sandbox fragments (system mounts, env,
	// network) that sandbox profiles: lists apply (#625). Packs
	// contribute entries like pools.
	SandboxProfiles map[string]Sandbox `yaml:"sandbox_profiles,omitempty"`
	// IsolationProfiles are named isolation fragments (user mapping,
	// groups, limits) that isolation profiles: lists apply (JOB-83).
	// Packs contribute entries like pools.
	IsolationProfiles map[string]Isolation `yaml:"isolation_profiles,omitempty"`
	// Attention configures `jobshop attention` (#185).
	Attention Attention `yaml:"attention"`
	// Hooks are guardrail commands (#188). Default none.
	Hooks []Hook `yaml:"hooks"`
	// Learnings configures the learning loop (#524).
	Learnings LearningsConfig `yaml:"learnings,omitempty"`
	// Gateway configures `jobshop gateway <name>` processes, by name.
	Gateway map[string]Gateway `yaml:"gateway"`
	// Identities are GitHub Apps and Linear tokens sessions act as (#200).
	Identities map[string]Identity `yaml:"identities"`
	// Subscriptions polls GitHub threads that tickets follow (#187).
	// Absent: off.
	Subscriptions *Subscriptions `yaml:"subscriptions"`
	// Linear configures the Linear webhook endpoint (#300).
	Linear Linear `yaml:"linear"`
	// Activity polls recent GitHub and Linear activity for Desk (#255).
	// Absent: off.
	Activity *Activity `yaml:"activity"`
	// Desk configures the first-party Desk and its generic RPC endpoint.
	Desk Desk `yaml:"desk,omitempty"`
	// Rooms declares persistent chat rooms and their gateway bindings,
	// reconciled into the database on controller start and reload.
	Rooms map[string]RoomConfig `yaml:"rooms,omitempty"`
	// Instances summarize each named CUE pack entry as loaded (#248). Not kept in
	// the last good config.
	Instances []pack.Instance `yaml:"-"`
	// Warnings are non-fatal configuration findings. The controller logs them.
	Warnings []string `yaml:"-"`
	// Watch is what a config watcher follows (#533), recorded at load.
	Watch pack.WatchPaths `yaml:"-"`
	// MetaPacks are extra allowed top-level ticket meta keys, beyond
	// BuiltinMetaPacks.
	MetaPacks []string `yaml:"meta_packs"`
	// Sources maps "pools.<name>", "agents.<name>", "triggers.<name>",
	// "workflows.<name>" and "prompt_rules.<name>" to the files that set
	// the entry, in merge order.
	Sources map[string][]string `yaml:"-"`
	// Disabled lists the entries set enabled: false (JOB-24). They were
	// validated, then removed from Pools, Workflows and Triggers.
	Disabled Disabled `yaml:"-"`
}

// LearningsConfig is the top-level learnings section (#524).
type LearningsConfig struct {
	// Kinds are the learning kinds agents may record: names or
	// path.Match globs (review-*, *). Packs add to the list. Empty: the
	// defaults, correction, failure and workaround.
	Kinds []string `yaml:"kinds,omitempty"`
	// ExpireAfter expires open learnings older than this (Go duration or
	// Nd) that have no PR and that no open issue or PR cites (JOB-220).
	// Default 14d; "0" turns it off.
	ExpireAfter Days `yaml:"expire_after,omitempty"`
}

// LearningKinds is the resolved kind patterns: Learnings.Kinds, or the
// defaults when unset.
func (c *Config) LearningKinds() []string {
	if len(c.Learnings.Kinds) == 0 {
		return domain.LearningKinds
	}
	return c.Learnings.Kinds
}

// DefaultLearningExpireAfter is the age at which an open learning expires.
const DefaultLearningExpireAfter = 14 * 24 * time.Hour

// Subscriptions configures the GitHub thread poller (#187).
type Subscriptions struct {
	// Interval between polls (Go duration). Default 1m.
	Interval Dur `yaml:"interval"`
	// ResumeWindow is how long after a ticket closed a new human comment
	// still reopens it (Go duration). Older: the comment is only recorded.
	// Default 168h.
	ResumeWindow Dur `yaml:"resume_window"`
	// Ignore lists logins whose comments are dropped, beyond bots.
	Ignore []string `yaml:"ignore"`
	// Bots lists bot logins (exact, with the [bot] suffix on GitHub, the
	// app actor id or name on Linear) whose comments and reviews are delivered
	// like a human's (#402). The host's own identities are dropped even
	// when listed. Authors does not apply to them.
	Bots []string `yaml:"bots"`
	// Authors, when set, are the only logins whose comments are
	// delivered (#340); the public repo's other commenters are dropped.
	// On Linear an entry is a user id, displayName or email; a full name
	// still matches but logs a warning (#595).
	Authors []string `yaml:"authors"`
}

// Activity configures the external activity poller (#255). Repos and
// teams come from the loaded config: every workflow repo and every Linear
// identity team.
type Activity struct {
	// Interval between polls (Go duration). Default 1m; GitHub's
	// X-Poll-Interval can only lengthen it.
	Interval Dur `yaml:"interval"`
	// Window is how long items are kept (Go duration). Default 168h.
	Window Dur `yaml:"window"`
	// MaxItems bounds the items kept per source (repo or team). Default 1000.
	MaxItems int `yaml:"max_items"`
	// Repos are polled besides the workflow repos.
	Repos []string `yaml:"repos"`
}

// Gateway.Network values. Matrix and Discord were removed (2026-11-06):
// Desk is the operator UI.
const (
	// GatewayA2A routes escalations to another agent over A2A (#547).
	GatewayA2A = "a2a"
)

// EscalationCauses are meta.escalation.cause values, the kinds an A2A
// gateway's escalations list names (the cause var of EscalationVars).
var EscalationCauses = []string{"run", "pool", "wait", "guard", "label"}

// Gateway is one A2A peer that escalations are sent to (#547).
type Gateway struct {
	Network string `yaml:"network"` // "a2a"
	// TokenFile holds the peer's bearer token. Tokens are never in the yaml.
	TokenFile Secret `yaml:"token_file"`
	Pool      string `yaml:"pool"` // a type: chat pool
	// DeskURL is Desk's base URL for links in messages. Empty: no link.
	DeskURL string `yaml:"desk_url"`
	// URL is the A2A peer's base URL; its agent card is fetched from
	// /.well-known/agent-card.json under it.
	URL string `yaml:"url,omitempty"`
	// Escalations are the escalation causes sent to the A2A peer: "all"
	// or a list of EscalationCauses. Empty: none.
	Escalations []string `yaml:"escalations,omitempty"`
	// Poll is the GetTask interval for a peer task (Go duration).
	// Default 30s.
	Poll Dur `yaml:"poll,omitempty"`
}

// Desk is the desk section. Desk reads it through config.show, so a
// reload applies without restarting Desk.
type Desk struct {
	// RPC narrows (deny) or widens (allow) methods API clients may call.
	RPC DeskRPC `yaml:"rpc,omitempty" json:"rpc"`
	// Embeds are web apps Desk shows as iframe tabs after the built-in
	// navigation, in this order (JOB-151). Service config only: a pack
	// cannot add one.
	Embeds []DeskEmbed `yaml:"embeds,omitempty" json:"embeds,omitempty"`
	// Access sets each proxy user's role. Absent: every user is admin.
	Access *DeskAccess `yaml:"access,omitempty" json:"access,omitempty"`
}

// Desk user roles, least to most access. The methods each allows are in
// rpc.RoleAllows.
const (
	RoleViewer   = "viewer"
	RoleOperator = "operator"
	RoleAdmin    = "admin"
)

// Roles lists the valid roles.
var Roles = []string{RoleViewer, RoleOperator, RoleAdmin}

// DeskAccess maps Desk proxy users (the --user-header value) to roles.
type DeskAccess struct {
	// DefaultRole is the role of a user not in Users. Default viewer.
	DefaultRole string `yaml:"default_role,omitempty" json:"default_role,omitempty"`
	// Users maps a user to a role.
	Users map[string]string `yaml:"users,omitempty" json:"users,omitempty"`
	// Projects limits a user to the listed projects. A user not listed
	// sees every project. An admin spans every project and cannot be listed.
	Projects map[string][]string `yaml:"projects,omitempty" json:"projects,omitempty"`
	// Tags assigns arbitrary team or group tags to a user, matched by
	// prompt_rules[].match.tags and reported in whoami.
	Tags map[string][]string `yaml:"tags,omitempty" json:"tags,omitempty"`
	// Identities maps a canonical user to external channel actors (such as
	// "discord:123456", "slack:U0123", "teams:oid") so messages and RPCs
	// from those channels inherit the user's role, projects, tags, prompt
	// rules and requester attribution.
	Identities map[string][]string `yaml:"identities,omitempty" json:"identities,omitempty"`
}

// RoleOf is the role of Desk proxy user u. Without an access block every
// user is admin, as before roles existed.
func (d Desk) RoleOf(u string) string {
	if d.Access == nil {
		return RoleAdmin
	}
	if r, ok := d.Access.Users[u]; ok {
		return r
	}
	if d.Access.DefaultRole != "" {
		return d.Access.DefaultRole
	}
	return RoleViewer
}

// ProjectsOf is the projects Desk proxy user u is limited to; nil means
// every project.
func (d Desk) ProjectsOf(u string) []string {
	if d.Access == nil {
		return nil
	}
	return d.Access.Projects[u]
}

// TagsOf returns the desk.access.tags assigned to Desk proxy user u.
func (d Desk) TagsOf(u string) []string {
	if d.Access == nil {
		return nil
	}
	return d.Access.Tags[u]
}

// CanonicalUser maps a Desk actor ("desk:<user>") or a configured external
// channel identity in desk.access.identities (e.g. "discord:123", "slack:U1")
// to its canonical user name.
func (d Desk) CanonicalUser(actor string) (string, bool) {
	if u, ok := strings.CutPrefix(actor, "desk:"); ok && u != "" {
		return u, true
	}
	if d.Access == nil {
		return "", false
	}
	for u, ids := range d.Access.Identities {
		if slices.Contains(ids, actor) {
			return u, true
		}
	}
	return "", false
}

// DeskRPC holds path.Match globs over admin method names.
type DeskRPC struct {
	Allow []string `yaml:"allow,omitempty" json:"allow,omitempty"`
	Deny  []string `yaml:"deny,omitempty" json:"deny,omitempty"`
}

func (d Desk) validate(projects map[string]Project) error {
	if err := checkGlobs("desk.rpc", slices.Concat(d.RPC.Allow, d.RPC.Deny), false); err != nil {
		return err
	}
	if a := d.Access; a != nil {
		if a.DefaultRole != "" && !slices.Contains(Roles, a.DefaultRole) {
			return fmt.Errorf("desk.access.default_role: %q is not one of %v", a.DefaultRole, Roles)
		}
		for _, u := range slices.Sorted(maps.Keys(a.Users)) {
			if u == "" || strings.TrimSpace(u) != u {
				return fmt.Errorf("desk.access.users: invalid user %q", u)
			}
			if !slices.Contains(Roles, a.Users[u]) {
				return fmt.Errorf("desk.access.users.%s: %q is not one of %v", u, a.Users[u], Roles)
			}
		}
		for _, u := range slices.Sorted(maps.Keys(a.Projects)) {
			if len(a.Projects[u]) == 0 {
				return fmt.Errorf("desk.access.projects.%s: list at least one project", u)
			}
			if d.RoleOf(u) == RoleAdmin {
				return fmt.Errorf("desk.access.projects.%s: an admin spans every project; give the user another role", u)
			}
			for _, p := range a.Projects[u] {
				if _, ok := projects[p]; !ok {
					return fmt.Errorf("desk.access.projects.%s: unknown project %q", u, p)
				}
			}
		}
		for _, u := range slices.Sorted(maps.Keys(a.Tags)) {
			if u == "" || strings.TrimSpace(u) != u {
				return fmt.Errorf("desk.access.tags: invalid user %q", u)
			}
			if len(a.Tags[u]) == 0 {
				return fmt.Errorf("desk.access.tags.%s: list at least one tag", u)
			}
			if err := checkLabels(a.Tags[u]); err != nil {
				return fmt.Errorf("desk.access.tags.%s: %w", u, err)
			}
		}
		seenID := map[string]string{}
		for _, u := range slices.Sorted(maps.Keys(a.Identities)) {
			if u == "" || strings.TrimSpace(u) != u {
				return fmt.Errorf("desk.access.identities: invalid user %q", u)
			}
			if len(a.Identities[u]) == 0 {
				return fmt.Errorf("desk.access.identities.%s: list at least one identity", u)
			}
			for _, id := range a.Identities[u] {
				switch {
				case id == "" || strings.ContainsAny(id, " \t\r\n"):
					return fmt.Errorf("desk.access.identities.%s: invalid identity %q", u, id)
				case strings.HasPrefix(id, "desk:") || id == "admin" || id == "controller":
					return fmt.Errorf("desk.access.identities.%s: reserved identity %q", u, id)
				case seenID[id] != "":
					return fmt.Errorf("desk.access.identities.%s: identity %q is already mapped to %s", u, id, seenID[id])
				}
				seenID[id] = u
			}
		}
	}
	return checkEmbeds(d.Embeds)
}

// Linear configures Linear push delivery (#300).
type Linear struct {
	// WebhookListen is the TCP address for POST /linear/webhook. Empty:
	// off, intake and replies are polled only. Linear must reach it, so a
	// host with no public endpoint needs a reverse proxy or tunnel.
	WebhookListen string `yaml:"webhook_listen"`
	// AskOnIssue posts worker questions and run escalations on a run's
	// Linear issue as a comment, adds Blocked for a question, and takes a
	// reply as the answer (#293). Default false (JOB-114): they stay on
	// Desk and Linear replies are ordinary comments.
	AskOnIssue bool `yaml:"ask_on_issue"`
}

// AsksOnIssue reports whether questions and escalations go to the Linear
// issue. Opt-in.
func (l Linear) AsksOnIssue() bool { return l.AskOnIssue }

// Project is one repo / work area.
type Project struct {
	// Prefix starts every ticket id, e.g. "js" gives js-0031w02j0r012.
	// Default: the project name.
	Prefix string `yaml:"prefix"`
	// IDs overrides the global ids block for this project (JOB-57).
	IDs *ids.Spec `yaml:"ids"`
	// Identities the project's sessions may act as (#200).
	Identities []string `yaml:"identities"`
}

// RepoPattern is a GitHub owner/name.
var RepoPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$`)

// varName is a valid template var name.
var varName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ActivityRepos lists the GitHub repos the activity poller reads: every
// workflow repo and activity.repos, sorted and unique.
func (c *Config) ActivityRepos() []string {
	var out []string
	for _, w := range c.Workflows {
		if RepoPattern.MatchString(w.Repo) {
			out = append(out, w.Repo)
		}
	}
	if c.Activity != nil {
		out = append(out, c.Activity.Repos...)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// ActivityTeams lists the Linear team keys of all Linear identities,
// sorted and unique. "*" is skipped: it names no team to poll.
func (c *Config) ActivityTeams() []string {
	var out []string
	for _, i := range c.Identities {
		if !IsLinear(i.Kind) {
			continue
		}
		for _, t := range i.Teams {
			if t != "*" {
				out = append(out, t)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// Duration parses an optional duration string already checked by Parse.
func Duration[S ~string](s S, def time.Duration) time.Duration {
	return Dur(s).Or(def)
}

// Prefix returns the id prefix for a project.
func (c *Config) Prefix(project string) string {
	if p, ok := c.Projects[project]; ok {
		return p.Prefix
	}
	return project
}

// IDSpec is the id generator for project: its own ids block, else the
// global one (JOB-57).
func (c *Config) IDSpec(project string) ids.Spec {
	if p, ok := c.Projects[project]; ok && p.IDs != nil {
		return p.IDs.Normal()
	}
	return c.IDs.Normal()
}

// BuiltinMetaPacks are the meta pack names jobshop itself writes (the
// controller, the gateway on escalation tickets, and Desk's attention
// chat key, meta.desk.attention_chat, #535).
var BuiltinMetaPacks = []string{"github", "linear", domain.MetaIssue, "trigger", "run", "gateway", "pool", "hook", "subscribe", "report", "question", "escalation", "upsert", "desk", domain.MetaRequester}

// KnownMetaPack reports whether name may be a top-level meta key: a
// built-in pack or one listed under meta_packs.
func (c *Config) KnownMetaPack(name string) bool {
	return slices.Contains(BuiltinMetaPacks, name) || slices.Contains(c.MetaPacks, name)
}

// checkA2AGateway checks a network: a2a gateway (#547). It has no rooms
// or senders: its only traffic is escalations it sends to the peer.
func (c *Config) checkA2AGateway(g Gateway) error {
	u, err := checkHTTPURL("url", g.URL)
	if err != nil {
		return err
	}
	if u.User != nil {
		return errors.New("url must not hold credentials; use token_file")
	}
	if g.TokenFile.IsZero() {
		return errors.New("token_file is required")
	}
	p, ok := c.Pools[g.Pool]
	if !ok {
		return fmt.Errorf("unknown pool %q", g.Pool)
	}
	if !p.Chat() {
		return fmt.Errorf("pool %s is not a chat pool", g.Pool)
	}
	for _, k := range g.Escalations {
		if k != "all" && !slices.Contains(EscalationCauses, k) {
			return fmt.Errorf("escalations: %q must be all or one of %v", k, EscalationCauses)
		}
	}
	return g.Poll.checkMin("poll", time.Second, "1s", false)
}

// PollDuration is Poll parsed, or 30s.
func (g Gateway) PollDuration() time.Duration { return g.Poll.Or(30 * time.Second) }
