package config

import (
	"bytes"
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/goccy/go-yaml"
	"github.com/goccy/go-yaml/ast"
	"github.com/goccy/go-yaml/parser"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/pack"
)

// Load reads and validates the root's config.
func Load(r Root) (*Config, error) {
	return LoadFile(r.Config())
}

// Parse decodes and validates config bytes with no packs or prompt files
// (they need a file location; see LoadFile). Unknown keys are rejected.
func Parse(b []byte) (*Config, error) {
	c, err := parse(b, nil)
	if err != nil {
		return nil, err
	}
	if err := c.checkSandboxes(); err != nil {
		return nil, err
	}
	return c, nil
}

// parseYAMLNode parses YAML bytes into the root AST node, or nil for empty documents.
func parseYAMLNode(b []byte) (ast.Node, error) {
	if len(bytes.TrimSpace(b)) == 0 {
		return nil, nil
	}
	f, err := parser.ParseBytes(b, 0)
	if err != nil {
		return nil, err
	}
	if len(f.Docs) == 0 || f.Docs[0].Body == nil {
		return nil, nil
	}
	return f.Docs[0].Body, nil
}

// parse validates merged config bytes. sources maps "section.name" to the
// files that set it, so errors can name the file to fix.
func parse(b []byte, sources map[string][]string) (*Config, error) {
	node, err := parseYAMLNode(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", FileName, err)
	}
	return parseNode(node, sources)
}

func parseNode(node ast.Node, sources map[string][]string) (*Config, error) {
	c := Config{Sources: sources}
	if node != nil && node.Type() != ast.NullType {
		// The typed decode below turns a number into a string, so pool
		// labels are checked as written on the parsed AST.
		if err := checkRawPoolLabels(node, c.sourceFile); err != nil {
			return nil, err
		}
		if err := yaml.NodeToValue(node, &c, yaml.Strict()); err != nil {
			return nil, fmt.Errorf("%s: %w", FileName, err)
		}
	}
	if err := c.checkAutomation(); err != nil {
		return nil, fmt.Errorf("%s: %w", FileName, err)
	}
	if c.Pack != "" {
		return nil, fmt.Errorf("%s: pack needs a config file location", FileName)
	}
	c.defaultProjects()
	for _, check := range []func() error{
		c.checkProjects, c.checkProfilesAndAgents, c.checkPools,
		c.checkRuntime, c.checkAutomationReferences, c.checkAttention, c.checkWorkflows,
	} {
		if err := check(); err != nil {
			return nil, err
		}
	}
	if err := c.dropDisabled(c.sourceFile); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) sourceFile(section, name string) string {
	if s := c.Sources[section+"."+name]; len(s) > 0 {
		return strings.Join(s, ", ")
	}
	return FileName
}

func (c *Config) defaultProjects() {
	if c.Projects == nil {
		c.Projects = map[string]Project{}
	}
	if c.DefaultProject == "" && len(c.Projects) == 1 {
		for name := range c.Projects {
			c.DefaultProject = name
		}
	}
}

func (c *Config) checkProjects() error {
	seen := map[string]string{}
	for name, p := range c.Projects {
		if err := checkName(c.sourceFile("projects", name)+": project name", name); err != nil {
			return err
		}
		if p.Prefix == "" {
			p.Prefix = name
			c.Projects[name] = p
		}
		if err := checkName(fmt.Sprintf("%s: project %s: prefix", c.sourceFile("projects", name), name), p.Prefix); err != nil {
			return err
		}
		if other, dup := seen[p.Prefix]; dup {
			return fmt.Errorf("%s: projects %s and %s share prefix %q", c.sourceFile("projects", name), other, name, p.Prefix)
		}
		seen[p.Prefix] = name
		if p.IDs != nil {
			if err := p.IDs.Check(); err != nil {
				return fmt.Errorf("%s: project %s: %w", c.sourceFile("projects", name), name, err)
			}
		}
	}
	if err := c.IDs.Check(); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	for name, i := range c.Identities {
		if err := checkName(FileName+": identity name", name); err != nil {
			return err
		}
		if err := checkIdentity(i); err != nil {
			return fmt.Errorf("%s: identity %s: %w", FileName, name, err)
		}
	}
	for name, p := range c.Projects {
		for _, id := range p.Identities {
			if _, ok := c.Identities[id]; !ok {
				return fmt.Errorf("%s: project %s: unknown identity %q", c.sourceFile("projects", name), name, id)
			}
		}
	}
	if c.DefaultProject != "" {
		if _, ok := c.Projects[c.DefaultProject]; !ok {
			return fmt.Errorf("%s: default_project %q is not defined", c.sourceFile("default_project", ""), c.DefaultProject)
		}
	}
	return nil
}

func (c *Config) checkProfilesAndAgents() error {
	if err := checkProfiles(c, "sandbox_profiles", c.SandboxProfiles); err != nil {
		return err
	}
	if err := checkProfiles(c, "isolation_profiles", c.IsolationProfiles); err != nil {
		return err
	}
	for name, a := range c.Agents {
		if err := checkName(c.sourceFile("agents", name)+": agent name", name); err != nil {
			return err
		}
		if a.Command == "" {
			return fmt.Errorf("%s: agent %s: command is required", c.sourceFile("agents", name), name)
		}
		if err := a.Sandbox.check(c.SandboxProfiles); err != nil {
			return fmt.Errorf("%s: agent %s: %w", c.sourceFile("agents", name), name, err)
		}
		if err := a.Isolation.check(c.IsolationProfiles); err != nil {
			return fmt.Errorf("%s: agent %s: %w", c.sourceFile("agents", name), name, err)
		}
		for _, p := range a.Credentials {
			if rest, ok := strings.CutPrefix(p, "~/"); !ok || rest == "" || strings.Contains(rest, "..") {
				return fmt.Errorf("%s: agent %s: credentials path %q must start with ~/ and stay under it", c.sourceFile("agents", name), name, p)
			}
		}
	}
	return nil
}

func (c *Config) checkPools() error {
	for name, p := range c.Pools {
		if err := checkName(c.sourceFile("pools", name)+": pool name", name); err != nil {
			return err
		}
		if p.Project == "" {
			p.Project = c.DefaultProject
		}
		if _, ok := c.Projects[p.Project]; !ok {
			return fmt.Errorf("%s: pool %s: unknown project %q", c.sourceFile("pools", name), name, p.Project)
		}
		if _, ok := c.Agents[p.Agent]; !ok {
			return fmt.Errorf("%s: pool %s: unknown agent %q", c.sourceFile("pools", name), name, p.Agent)
		}
		if p.Dir == "" && p.Repo == "" {
			return fmt.Errorf("%s: pool %s: set dir or repo", c.sourceFile("pools", name), name)
		}
		if err := p.checkRepos(); err != nil {
			return fmt.Errorf("%s: pool %s: %w", c.sourceFile("pools", name), name, err)
		}
		if p.PromptFile != "" {
			return fmt.Errorf("%s: pool %s: prompt_file needs a config file location", c.sourceFile("pools", name), name)
		}
		if err := p.Sandbox.check(c.SandboxProfiles); err != nil {
			return fmt.Errorf("%s: pool %s: %w", c.sourceFile("pools", name), name, err)
		}
		if err := p.Isolation.check(c.IsolationProfiles); err != nil {
			return fmt.Errorf("%s: pool %s: %w", c.sourceFile("pools", name), name, err)
		}
		if p.Type != "" && p.Type != PoolChat {
			return fmt.Errorf("%s: pool %s: type %q must be empty or %q", c.sourceFile("pools", name), name, p.Type, PoolChat)
		}
		if p.Attach != "" && p.Attach != AttachRW {
			return fmt.Errorf("%s: pool %s: attach %q must be empty or %q", c.sourceFile("pools", name), name, p.Attach, AttachRW)
		}
		switch p.Interrupt {
		case "", InterruptAllow, InterruptQueue, InterruptRefuse:
		default:
			return fmt.Errorf("%s: pool %s: interrupt %q must be %q, %q or %q", c.sourceFile("pools", name), name, p.Interrupt, InterruptAllow, InterruptQueue, InterruptRefuse)
		}
		// An unknown admin method is dropped with a warning, not fatal: a
		// pack or last good config written for a newer binary must not stop
		// an older one from starting (#325). The grant is simply not given.
		var admin []string
		for _, m := range p.Admin {
			if !slices.Contains(PoolAdminMethods, m) {
				c.Warnings = append(c.Warnings, fmt.Sprintf("%s: pool %s: admin method %q is unknown to this binary, ignored (known: %s)", c.sourceFile("pools", name), name, m, strings.Join(PoolAdminMethods, ", ")))
				continue
			}
			admin = append(admin, m)
		}
		if len(admin) != len(p.Admin) {
			p.Admin = admin
		}
		for _, id := range p.Identities {
			if _, ok := c.Identities[id]; !ok {
				return fmt.Errorf("%s: pool %s: unknown identity %q", c.sourceFile("pools", name), name, id)
			}
		}
		if err := checkLabels(p.Labels); err != nil {
			return fmt.Errorf("%s: pool %s: labels: %w", c.sourceFile("pools", name), name, err)
		}
		if p.MaxSessions < 0 {
			return fmt.Errorf("%s: pool %s: max_sessions must be >= 0", c.sourceFile("pools", name), name)
		}
		if p.MinSessions < 0 || p.MinSessions > p.MaxSessions {
			return fmt.Errorf("%s: pool %s: min_sessions must be between 0 and max_sessions", c.sourceFile("pools", name), name)
		}
		if p.MinSessions > 0 && p.Chat() {
			return fmt.Errorf("%s: pool %s: min_sessions does not apply to chat pools", c.sourceFile("pools", name), name)
		}
		if p.MaxTickets < 0 {
			return fmt.Errorf("%s: pool %s: max_tickets must be >= 0", c.sourceFile("pools", name), name)
		}
		if p.MaxTickets > 0 && p.Chat() {
			return fmt.Errorf("%s: pool %s: max_tickets does not apply to chat pools", c.sourceFile("pools", name), name)
		}
		if err := cmp.Or(
			p.IdleTimeout.check("idle_timeout"),
			p.TurnTimeout.check("turn_timeout"),
			p.ScaleDownAfter.check("scale_down_after"),
		); err != nil {
			return fmt.Errorf("%s: pool %s: %w", c.sourceFile("pools", name), name, err)
		}
		c.Pools[name] = p
	}
	return nil
}

func (c *Config) checkRuntime() error {
	if err := c.Defaults.Sandbox.check(c.SandboxProfiles); err != nil {
		return fmt.Errorf("%s: defaults: %w", FileName, err)
	}
	if err := c.Defaults.Isolation.check(c.IsolationProfiles); err != nil {
		return fmt.Errorf("%s: defaults: %w", FileName, err)
	}
	if err := c.Defaults.checkLabelRules(c); err != nil {
		return err
	}
	for _, d := range c.SharedTools {
		if !filepath.IsAbs(d) {
			return fmt.Errorf("%s: shared_tools: %q must be absolute", FileName, d)
		}
	}
	if err := c.Store.check(); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if err := c.validateIngest(); err != nil {
		return err
	}
	if err := c.Desk.validate(c.Projects); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if err := c.validateAdmission(); err != nil {
		return err
	}
	if err := c.Redact.compile(); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if err := cmp.Or(
		c.Ingest.Retention.check("ingest.retention", "14d, 72h"),
		c.WriteKeys.Retention.check("write_keys.retention", "48h, 2d"),
		c.Artifacts.Retention.check("artifacts.retention", "90d"),
		c.Sessions.PruneAfter.check("sessions.prune_after", "30d"),
		c.Reload.Debounce.check("reload.debounce"),
	); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if c.Artifacts.MaxBytes < 0 {
		return fmt.Errorf("%s: artifacts.max_bytes must be >= 0", FileName)
	}
	if err := c.Journal.check(); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if c.Limits.MaxSessions < 0 {
		return fmt.Errorf("%s: limits.max_sessions must be >= 0", FileName)
	}
	if err := c.Limits.Cgroup.check(); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if w, err := c.Limits.checkDriver(); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	} else if w != "" {
		c.Warnings = append(c.Warnings, FileName+": "+w)
	}
	if s := c.Subscriptions; s != nil {
		if err := cmp.Or(s.Interval.check("interval"), s.ResumeWindow.check("resume_window")); err != nil {
			return fmt.Errorf("%s: subscriptions: %w", FileName, err)
		}
	}
	if a := c.Activity; a != nil {
		if err := cmp.Or(a.Interval.check("interval"), a.Window.check("window")); err != nil {
			return fmt.Errorf("%s: activity: %w", FileName, err)
		}
		if a.MaxItems < 0 {
			return fmt.Errorf("%s: activity: max_items must not be negative", FileName)
		}
		for _, r := range a.Repos {
			if !RepoPattern.MatchString(r) {
				return fmt.Errorf("%s: activity: repo %q must be owner/name", FileName, r)
			}
		}
	}
	return nil
}

func (c *Config) checkAutomationReferences() error {
	for name, g := range c.Gateway {
		if err := c.checkGateway(g); err != nil {
			return fmt.Errorf("%s: gateway %s: %w", FileName, name, err)
		}
	}
	for name, tr := range c.Triggers {
		if err := c.checkTrigger(name, &tr); err != nil {
			return fmt.Errorf("%s: trigger %s: %w", c.sourceFile("triggers", name), name, err)
		}
		c.Triggers[name] = tr
	}
	for i, h := range c.Hooks {
		if err := c.checkHook(h); err != nil {
			return fmt.Errorf("%s: hooks[%d]: %w", FileName, i, err)
		}
	}
	for _, k := range c.Learnings.Kinds {
		if err := domain.ValidKindPattern(k); err != nil {
			return fmt.Errorf("%s: learnings.kinds: %w", FileName, err)
		}
	}
	if err := c.Learnings.ExpireAfter.checkNonNeg("learnings.expire_after"); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if err := c.checkResources(); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if err := c.checkRooms(); err != nil {
		return err
	}
	return nil
}

func (c *Config) checkAttention() error {
	if err := c.Attention.ResourceWait.check("attention.resource_wait"); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	if c.Attention.PrestartMax < 0 {
		return fmt.Errorf("%s: attention.prestart_max must be >= 0", FileName)
	}
	if p := c.Attention.PrestartPool; p != "" {
		if pl, ok := c.Pools[p]; !ok || !pl.Chat() {
			return fmt.Errorf("%s: attention.prestart_pool %q is not a chat pool (type: chat)", FileName, p)
		}
	}
	if err := c.Attention.OrphanAge.checkOrOff("attention.orphan_age"); err != nil {
		return fmt.Errorf("%s: %w", FileName, err)
	}
	return nil
}

func (c *Config) checkWorkflows() error {
	for name, w := range c.Workflows {
		if err := c.checkWorkflow(name, &w); err != nil {
			return fmt.Errorf("%s: workflow %s: %w", c.sourceFile("workflows", name), name, err)
		}
	}
	if c.Escalation != nil {
		if err := c.checkEscalation(c.Escalation); err != nil {
			return fmt.Errorf("%s: escalation: %w", FileName, err)
		}
	}
	if err := c.checkRules(); err != nil {
		return err
	}
	return nil
}

func (c *Config) checkGateway(g Gateway) error {
	if g.Network != GatewayA2A {
		return fmt.Errorf("network %q must be %q (Matrix and Discord were removed; use Desk)", g.Network, GatewayA2A)
	}
	return c.checkA2AGateway(g)
}

// IncludeKey lists files merged under the root config before its own keys
// (#531). The NixOS module writes the keys it owns (identities, gateway,
// sandbox defaults, telemetry, live packs) to jobshop.module.yaml, so a
// user-managed jobshop.yaml holds only the user's keys and names the
// module file here. An explicit key, not a jobshop.d/ lookup, so the
// file says where every key comes from.
const IncludeKey = "include"

// appendedKeys are top-level lists an include adds to instead of
// replacing: both files contribute shared tool dirs, prompt rules and hooks.
var appendedKeys = []string{"shared_tools", "prompt_rules", "hooks"}

// applyIncludes merges the files named by top's include list (paths
// relative to dir) and then top itself. Maps merge per key, the
// including file winning; appendedKeys concatenate, includes first.
// Included files cannot include others.
func applyIncludes(top map[string]any, dir, name string) (map[string]any, error) {
	raw, ok := top[IncludeKey]
	if !ok {
		return top, nil
	}
	delete(top, IncludeKey)
	list, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("%s: include must be a list of file paths", name)
	}
	merged := map[string]any{}
	for i, e := range list {
		p, ok := e.(string)
		if !ok || p == "" {
			return nil, fmt.Errorf("%s: include[%d] must be a file path", name, i)
		}
		if !filepath.IsAbs(p) {
			p = filepath.Join(dir, p)
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("%s: include[%d]: %w", name, i, err)
		}
		m, err := pack.DecodeMap(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", filepath.Base(p), err)
		}
		if _, nested := m[IncludeKey]; nested {
			return nil, fmt.Errorf("%s: included files cannot include others", filepath.Base(p))
		}
		mergeTop(merged, m)
	}
	mergeTop(merged, top)
	return merged, nil
}

func mergeTop(dst, src map[string]any) {
	for k, v := range src {
		if slices.Contains(appendedKeys, k) {
			old, _ := dst[k].([]any)
			add, ok := v.([]any)
			if ok {
				dst[k] = append(slices.Clone(old), add...)
				continue
			}
		}
		dst[k] = pack.MergeValue(dst[k], v)
	}
}
