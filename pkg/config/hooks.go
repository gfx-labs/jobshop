package config

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/pack"
)

// Hook points. HookAction covers a session's outside actions, which the
// session reports with `jobshop guard <action>` before doing them.
const (
	HookClaim  = "claim"  // before a session claims a ticket
	HookAction = "action" // before push, pr-create, merge, comment, message
	HookMerge  = "merge"  // before a merge (also an action)
	// HookIntake runs on untrusted Linear issue text before it reaches a
	// prompt: run start for a Linear issue, subscription delivery (#288).
	HookIntake = "intake"
)

// HookPoints lists the valid Hook.On values.
var HookPoints = []string{HookClaim, HookAction, HookMerge, HookIntake}

// ActionLinearAPIMutation is the action name `jobshop linear api` guards
// a mutation with (#546); hooks list it in actions, next to the gh
// action names (pr-create, merge, comment, ...) in pkg/transport/cli/gh.go.
const ActionLinearAPIMutation = "linear-api-mutation"

// Hook is a guardrail command run at a fixed point (#188). It gets a JSON
// event on stdin and answers on stdout with one JSON object
// {"decision": "allow"|"deny"|"ask_human", "reason": "..."}. Empty
// stdout with exit 0 is allow; a non-zero exit, a timeout or bad output
// is deny (fail closed).
type Hook struct {
	On string `yaml:"on"`
	// Exactly one of Command (sh -c in the root dir, JSON on stdin, the
	// answer on stdout), URL (HTTP POST of the JSON, the answer in the
	// response body, signed with SecretFile like admission url hooks) and
	// Handler (a Starlark file.star:function called as fn(event, args)).
	Command    string         `yaml:"command"`
	URL        string         `yaml:"url"`
	Handler    string         `yaml:"handler,omitempty"`
	Args       map[string]any `yaml:"args,omitempty"`
	SecretFile Secret         `yaml:"secret_file"`
	Retry      HTTPRetry      `yaml:"retry"` // url only
	// Actions limits an action hook to these action names; empty is all.
	Actions []string `yaml:"actions"`
	// Pools limits the hook to sessions of these pools; empty is all.
	Pools   []string `yaml:"pools"`
	Timeout string   `yaml:"timeout"` // Go duration per try, default 30s
}

// Applies reports whether h runs for point on, the action and pool.
func (h Hook) Applies(on, action, pool string) bool {
	match := h.On == on || (h.On == HookAction && on == HookMerge)
	if !match {
		return false
	}
	if len(h.Actions) > 0 && !slices.Contains(h.Actions, action) {
		return false
	}
	return len(h.Pools) == 0 || slices.Contains(h.Pools, pool)
}

func (c *Config) checkHook(h Hook) error {
	if !slices.Contains(HookPoints, h.On) {
		return fmt.Errorf("on %q must be one of %v", h.On, HookPoints)
	}
	if h.Handler != "" {
		if h.Command != "" || h.URL != "" {
			return errors.New("set exactly one of command, url and handler")
		}
		if h.On == HookIntake {
			return errors.New("handler is not supported for on: intake")
		}
		if !h.SecretFile.IsZero() || h.Retry != (HTTPRetry{}) {
			return errors.New("secret_file and retry are for url hooks")
		}
	} else if err := checkHookURL(h.Command, h.URL, h.SecretFile, h.Retry); err != nil {
		return err
	} else if len(h.Args) > 0 {
		return errors.New("args needs handler")
	}
	if len(h.Actions) > 0 && (h.On == HookClaim || h.On == HookIntake) {
		return errors.New("actions needs on: action or merge")
	}
	for _, p := range h.Pools {
		if _, ok := c.Pools[p]; !ok {
			return fmt.Errorf("unknown pool %q", p)
		}
	}
	if h.Timeout != "" {
		if Duration(h.Timeout, 0) == 0 {
			return fmt.Errorf("timeout %q must be a positive duration", h.Timeout)
		}
	}
	return nil
}

// checkHookPrograms compiles callbacks without credentials or capability grants.
func (c *Config) checkHookPrograms(watch *pack.WatchPaths) error {
	groups := map[string][]string{}
	arities := map[string][]int{}
	add := func(entry string, positional int) error {
		if err := addHookEntry(groups, entry); err != nil {
			return err
		}
		if entry != "" {
			arities[entry] = append(arities[entry], positional)
		}
		return nil
	}
	for _, e := range c.ScriptEntries() {
		if err := add(e.Entry, e.Positional); err != nil {
			return err
		}
	}
	options := automation.Options{}
	options.Limits.Steps = c.Automation.MaxSteps
	options.Limits.OutputBytes = c.Automation.OutputBytes
	if c.Automation.Timeout != "" {
		options.Limits.Duration, _ = time.ParseDuration(c.Automation.Timeout)
	}
	for _, dir := range slices.Sorted(maps.Keys(groups)) {
		entries := groups[dir]
		slices.Sort(entries)
		entries = slices.Compact(entries)
		engine, err := automation.Load(context.Background(), dir, entries, options)
		if err != nil {
			return fmt.Errorf("%w: validate hooks in %s: %w", pack.ErrPack, dir, err)
		}
		for _, entry := range entries {
			for _, positional := range arities[filepath.Join(dir, entry)] {
				if err := engine.CheckArity(entry, positional); err != nil {
					return fmt.Errorf("%w: validate hook %s: %w", pack.ErrPack, filepath.Join(dir, entry), err)
				}
			}
		}
		for _, file := range engine.Files() {
			watch.AddFile(file)
		}
	}
	return nil
}

func addHookEntry(groups map[string][]string, entry string) error {
	if entry == "" {
		return nil
	}
	file, function, ok := strings.Cut(entry, ":")
	if !ok || function == "" {
		return fmt.Errorf("%w: hook %q must be file.star:function", pack.ErrPack, entry)
	}
	dir := filepath.Dir(file)
	groups[dir] = append(groups[dir], filepath.Base(file)+":"+function)
	return nil
}

// HookScope records every pool and workflow reference owner's callbacks
// can resolve now, as a run pins it at start (see store.RunScope).
func (c *Config) HookScope(owner string) *domain.RunScope {
	scope := &domain.RunScope{Pools: map[string]domain.ScopeRef{}, Workflows: map[string]domain.ScopeRef{}}
	var prefixes []string
	for _, in := range c.Instances {
		if in.Prefix != "" {
			prefixes = append(prefixes, in.Prefix)
		}
		if in.PoolPrefix != "" {
			prefixes = append(prefixes, in.PoolPrefix)
		}
	}
	add := func(kind, name, project string, into map[string]domain.ScopeRef) {
		inputs := []string{name}
		for _, prefix := range prefixes {
			if local, ok := strings.CutPrefix(name, prefix); ok && local != "" {
				inputs = append(inputs, local)
			}
		}
		for _, input := range inputs {
			if resolved, err := c.ResolveHookReference(owner, kind, input); err == nil && resolved == name {
				into[input] = domain.ScopeRef{Name: name, Project: project}
			}
		}
	}
	for name, pool := range c.Pools {
		add("pool", name, pool.Project, scope.Pools)
	}
	for name, w := range c.Workflows {
		add("workflow", name, w.Project, scope.Workflows)
	}
	return scope
}

// ResolvePinnedHookReference resolves name now and requires the run's
// pinned scope to have accepted the same target in the same project.
func (c *Config) ResolvePinnedHookReference(owner, kind, name string, scope *domain.RunScope) (string, error) {
	resolved, err := c.ResolveHookReference(owner, kind, name)
	if err != nil || scope == nil {
		return resolved, err
	}
	pinned, project := scope.Pools, c.Pools[resolved].Project
	if kind == "workflow" {
		pinned, project = scope.Workflows, c.Workflows[resolved].Project
	}
	if ref, ok := pinned[name]; !ok || ref != (domain.ScopeRef{Name: resolved, Project: project}) {
		return "", fmt.Errorf("%s %q is outside the scope %s accepted when the run started", kind, name, owner)
	}
	return resolved, nil
}

// hookInstance is the pack instance that declares owner ("workflows.x" or
// "triggers.x"), or nil.
func (c *Config) hookInstance(owner string) *pack.Instance {
	section, ownerName, _ := strings.Cut(owner, ".")
	for i := range c.Instances {
		in := &c.Instances[i]
		if section == "workflows" && slices.Contains(in.Workflows, ownerName) || section == "triggers" && slices.Contains(in.Triggers, ownerName) {
			return in
		}
	}
	return nil
}

func hookCandidates(in pack.Instance, kind string) []string {
	if kind == "workflow" {
		return in.Workflows
	}
	return in.Pools
}

// HookReadName maps a pool or workflow name a hook reads with tickets(),
// runs() or sessions() to its own instance's prefixed name when that
// exists, the way ResolveHookReference does for actions (#1221). A pool
// of an instance with pools_from takes that prefix instead (JOB-207). Any
// other name is returned unchanged: reads see the whole store.
func (c *Config) HookReadName(owner, kind, name string) string {
	own := c.hookInstance(owner)
	if name == "" || own == nil {
		return name
	}
	prefix := own.Prefix
	if kind == "pool" && own.PoolsFrom != "" {
		prefix = own.PoolPrefix
	}
	if prefix != "" && slices.Contains(hookCandidates(*own, kind), prefix+name) {
		return prefix + name
	}
	return name
}

// ResolveHookReference keeps dynamic references inside the declaring instance.
func (c *Config) ResolveHookReference(owner, kind, name string) (string, error) {
	if !strings.Contains(owner, ".") {
		return "", fmt.Errorf("hook owner must name its configuration section")
	}
	own := c.hookInstance(owner)
	candidates := func(in pack.Instance) []string { return hookCandidates(in, kind) }
	name = c.HookReadName(owner, kind, name)
	if own != nil {
		for _, in := range c.Instances {
			if slices.Contains(candidates(in), name) && !slices.Contains(candidates(*own), name) {
				return "", fmt.Errorf("%s %q is outside %s's pack instance", kind, name, owner)
			}
		}
	}
	if kind == "workflow" {
		if _, ok := c.Workflows[name]; !ok {
			return "", fmt.Errorf("unknown workflow %q", name)
		}
	} else if _, ok := c.Pools[name]; !ok {
		return "", fmt.Errorf("unknown pool %q", name)
	}
	return name, nil
}

// Automation grants capabilities to trusted Starlark hooks, not to agent sessions.
type Automation struct {
	HTTP  bool `yaml:"http,omitempty"`
	Shell bool `yaml:"shell,omitempty"`
	// GitHub enables the github built-in, authenticated by the GitHub
	// identity covering the repo of each call.
	GitHub bool `yaml:"github,omitempty"`
	// Linear enables the linear built-in, authenticated by the Linear
	// identity covering the team of each call.
	Linear      bool                            `yaml:"linear,omitempty"`
	Timeout     string                          `yaml:"timeout,omitempty"`
	MaxSteps    uint64                          `yaml:"max_steps,omitempty"`
	OutputBytes int                             `yaml:"output_bytes,omitempty"`
	Credentials map[string]AutomationCredential `yaml:"credentials,omitempty"`
}

// AutomationCredential binds a host-managed header secret to exact HTTP origins.
type AutomationCredential struct {
	Origins []string `yaml:"origins"`
	Header  string   `yaml:"header"`
	Prefix  string   `yaml:"prefix,omitempty"`
	Secret  Secret   `yaml:"secret"`
}

// Jev configures the optional model-decision capability for Starlark hooks.
type Jev struct {
	Enabled  bool   `yaml:"enabled,omitempty"`
	Endpoint string `yaml:"endpoint,omitempty"`
	APIKey   Secret `yaml:"api_key,omitempty"`
}

func (c *Config) checkAutomation() error {
	if c.Automation.Timeout != "" {
		d, err := time.ParseDuration(c.Automation.Timeout)
		if err != nil || d <= 0 {
			return errors.New("automation.timeout must be a positive Go duration")
		}
	}
	if c.Automation.OutputBytes < 0 {
		return errors.New("automation.output_bytes must not be negative")
	}
	for name, credential := range c.Automation.Credentials {
		if !namePattern.MatchString(name) {
			return fmt.Errorf("automation.credentials: invalid name %q", name)
		}
		if len(credential.Origins) == 0 || credential.Secret.IsZero() {
			return fmt.Errorf("automation.credentials.%s: origins and secret are required", name)
		}
		if !validHeaderName(credential.Header) {
			return fmt.Errorf("automation.credentials.%s.header must be an HTTP header name", name)
		}
		if strings.ContainsAny(credential.Prefix, "\r\n") {
			return fmt.Errorf("automation.credentials.%s.prefix must not contain newlines", name)
		}
		for _, origin := range credential.Origins {
			u, err := automationURL(origin)
			if err != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
				return fmt.Errorf("automation.credentials.%s.origins: expected an HTTP origin without path or query", name)
			}
		}
	}
	if c.Jev.Enabled {
		if _, err := automationURL(c.Jev.Endpoint); err != nil {
			return errors.New("jev.endpoint must be an absolute HTTP(S) URL without credentials or fragment")
		}
		if c.Jev.APIKey.IsZero() {
			return errors.New("jev.api_key is required when Jev is enabled")
		}
	}
	return nil
}

func automationURL(value string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("expected an absolute HTTP(S) URL without credentials or fragment")
	}
	return u, nil
}

func validHeaderName(name string) bool {
	if name == "" || http.CanonicalHeaderKey(name) == "" {
		return false
	}
	for _, r := range name {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", r) {
			continue
		}
		return false
	}
	return true
}
