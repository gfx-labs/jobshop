package config

import (
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Sandbox backends (#262).
const (
	SandboxNone       = "none"
	SandboxBubblewrap = "bubblewrap"
	// NetworkPasta gives the agent a private network namespace through
	// passt's pasta, filtered by Deny (#388).
	NetworkPasta = "pasta"
)

// Sandbox configures how a session's agent is confined (#262). It is set
// under defaults, on agents and on pools. Backend and Network: the pool's
// wins over the agent's over the default. RO, RW, Hide, Guidance, Deny and EnvKeep
// are appended: the default's, then the agent's, then the pool's. Paths
// may start with "~/" for the controller's HOME.
//
// Jobshop's code holds no host paths or env names (#625): the system
// mounts an agent needs (/nix/store, /usr/lib, ...) and the env it keeps
// come from config, directly or through named Profiles.
type Sandbox struct {
	// Profiles names sandbox_profiles entries applied before this level's
	// own fields, in order.
	Profiles []string `yaml:"profiles"`
	// Backend is "none" or "bubblewrap". Empty inherits.
	Backend string `yaml:"backend"`
	// RO lists extra read-only binds; missing ones are skipped.
	RO []string `yaml:"ro"`
	// RW lists extra read-write binds, created if missing.
	RW []string `yaml:"rw"`
	// Hide lists paths covered by an empty tmpfs.
	Hide []string `yaml:"hide"`
	// Guidance lists the operator's guidance files and dirs (~/.agents,
	// ~/.jcode/prompt-overlay.md) bound read-only at the same path, over
	// any rw bind such as a mapped user's ~/.jcode (JOB-51). Missing ones
	// are skipped. A path holding an agent credentials file is refused:
	// credentials are copied, never bound (JOB-19). Appended like RO.
	Guidance []string `yaml:"guidance"`
	// Network is "host", "none" or "pasta". Empty inherits; default host.
	Network string `yaml:"network"`
	// Deny lists CIDRs the agent cannot reach; needs network pasta.
	// Appended like RO.
	Deny []string `yaml:"deny"`
	// EnvKeep lists controller env names passed into the sandbox on top
	// of the spec env; a trailing * keeps every name with that prefix.
	// bwrap clears the rest.
	EnvKeep []string `yaml:"env_keep"`
	// DNS is pasta's DNS forwarding (JOB-20, acphost#124): queries the agent
	// sends to Forward inside the namespace go to Host on the host side.
	// Needs network pasta. Nil inherits; unset keeps pasta's default.
	DNS *SandboxDNS `yaml:"dns"`
	// ResolvConf is a host file bound read-only over /etc/resolv.conf in
	// the sandbox, usually naming DNS.Forward. Empty inherits.
	ResolvConf string `yaml:"resolv_conf"`
	// DNSCheck is a host name a pasta sandbox must resolve before the
	// pool's first session spawns; on failure the pool is quarantined.
	// Empty inherits; unset skips the check.
	DNSCheck string `yaml:"dns_check"`
	// Overlay merges layer dirs onto one target per key (JOB-55). Layers
	// for a target are appended like RO; Mode takes the most specific
	// level that sets it. Needs backend bubblewrap.
	Overlay map[string]SandboxOverlay `yaml:"overlay"`
}

// Overlay modes (JOB-55).
const (
	OverlayRO      = "ro"
	OverlayTmp     = "tmp"
	OverlayPersist = "persist"
)

// MaxOverlayLayers bounds a target's merged layers (acphost's limit).
const MaxOverlayLayers = 500

// SandboxOverlay is one overlay target's layers, lowest first, and mode:
// ro (default), tmp (writes discarded when the session ends) or persist
// (writes kept in an upper dir under the session dir).
type SandboxOverlay struct {
	Layers []string `yaml:"layers"`
	Mode   string   `yaml:"mode"`
}

// SandboxDNS is passed to pasta as --dns-forward and --dns-host. Both are
// IP addresses; jobshop picks no defaults (host config sets them).
type SandboxDNS struct {
	Forward string `yaml:"forward"`
	Host    string `yaml:"host"`
}

// Defaults are host-wide settings agents and pools inherit.
type Defaults struct {
	Sandbox   *Sandbox   `yaml:"sandbox"`
	Isolation *Isolation `yaml:"isolation"`
	// SandboxByLabel and IsolationByLabel apply to every pool that carries
	// all of a rule's labels (JOB-83), after the defaults above and before
	// the agent's and the pool's own settings. Rules apply in list order.
	SandboxByLabel   []SandboxRule   `yaml:"sandbox_by_label,omitempty"`
	IsolationByLabel []IsolationRule `yaml:"isolation_by_label,omitempty"`
}

// SandboxRule is a sandbox scoped by pool labels: the fields of Sandbox
// (profiles included) apply to each pool carrying every label in Labels.
type SandboxRule struct {
	Labels  []string `yaml:"labels"`
	Sandbox `yaml:",inline"`
}

// IsolationRule is SandboxRule for isolation.
type IsolationRule struct {
	Labels    []string `yaml:"labels"`
	Isolation `yaml:",inline"`
}

func isSandboxPath(p string) bool {
	return strings.HasPrefix(p, "~/") || filepath.IsAbs(p)
}

func (s *Sandbox) profileNames() []string  { return s.Profiles }
func (r SandboxRule) ruleLabels() []string { return r.Labels }
func (r SandboxRule) ruleValue() *Sandbox  { return &r.Sandbox }

func (s *Sandbox) check(profiles map[string]Sandbox) error {
	if s == nil {
		return nil
	}
	if err := checkProfileRefs("sandbox", "sandbox_profiles", s.Profiles, profiles); err != nil {
		return err
	}
	for _, k := range s.EnvKeep {
		if k == "" || k == "*" || strings.ContainsAny(strings.TrimSuffix(k, "*"), "=*") {
			return fmt.Errorf("sandbox env_keep %q must be a name or a prefix ending in *", k)
		}
	}
	switch s.Backend {
	case "", SandboxNone, SandboxBubblewrap:
	default:
		return fmt.Errorf("sandbox backend %q must be %s or %s", s.Backend, SandboxNone, SandboxBubblewrap)
	}
	switch s.Network {
	case "", "host", "none", NetworkPasta:
	default:
		return fmt.Errorf("sandbox network %q must be host, none or %s", s.Network, NetworkPasta)
	}
	if err := checkDeny(s.Network, s.Deny); err != nil {
		return err
	}
	if err := checkDNS(s); err != nil {
		return err
	}
	if err := checkOverlay(s.Overlay); err != nil {
		return err
	}
	for _, l := range [][]string{s.RO, s.RW, s.Hide, s.Guidance} {
		for _, p := range l {
			if !isSandboxPath(p) {
				return fmt.Errorf("sandbox path %q must be absolute or start with ~/", p)
			}
		}
	}
	return nil
}

// checkOverlay validates one level's overlay targets. Layers must exist
// at load; one that disappears later quarantines the pool at spawn.
func checkOverlay(ov map[string]SandboxOverlay) error {
	for dst, o := range ov {
		if !isSandboxPath(dst) {
			return fmt.Errorf("sandbox overlay target %q must be absolute or start with ~/", dst)
		}
		switch o.Mode {
		case "", OverlayRO, OverlayTmp, OverlayPersist:
		default:
			return fmt.Errorf("sandbox overlay %s: mode %q must be %s, %s or %s", dst, o.Mode, OverlayRO, OverlayTmp, OverlayPersist)
		}
		if len(o.Layers) > MaxOverlayLayers {
			return fmt.Errorf("sandbox overlay %s: %d layers, over the limit of %d", dst, len(o.Layers), MaxOverlayLayers)
		}
		for _, l := range o.Layers {
			if !filepath.IsAbs(l) {
				return fmt.Errorf("sandbox overlay %s: layer %q must be absolute", dst, l)
			}
			st, err := os.Stat(l)
			if err != nil {
				return fmt.Errorf("sandbox overlay %s: layer: %w", dst, err)
			}
			if !st.IsDir() {
				return fmt.Errorf("sandbox overlay %s: layer %s is not a directory", dst, l)
			}
		}
	}
	return nil
}

// checkMergedOverlay checks what only the merged sandbox shows: the
// backend and the per-target layer count.
func checkMergedOverlay(sb Sandbox) error {
	if len(sb.Overlay) == 0 {
		return nil
	}
	if sb.Backend != SandboxBubblewrap {
		return fmt.Errorf("sandbox overlay needs backend %s", SandboxBubblewrap)
	}
	for dst, o := range sb.Overlay {
		if len(o.Layers) == 0 {
			return fmt.Errorf("sandbox overlay %s has no layers", dst)
		}
		if len(o.Layers) > MaxOverlayLayers {
			return fmt.Errorf("sandbox overlay %s: %d merged layers, over the limit of %d", dst, len(o.Layers), MaxOverlayLayers)
		}
	}
	return nil
}

// checkDNS validates the pasta DNS settings (JOB-20).
func checkDNS(s *Sandbox) error {
	if s.DNS != nil {
		if s.Network != "" && s.Network != NetworkPasta {
			return fmt.Errorf("sandbox dns needs network %s", NetworkPasta)
		}
		if _, err := netip.ParseAddr(s.DNS.Forward); err != nil {
			return fmt.Errorf("sandbox dns.forward %q must be an IP address", s.DNS.Forward)
		}
		if s.DNS.Host != "" {
			if _, err := netip.ParseAddr(s.DNS.Host); err != nil {
				return fmt.Errorf("sandbox dns.host %q must be an IP address", s.DNS.Host)
			}
		}
	}
	if p := s.ResolvConf; p != "" && !isSandboxPath(p) {
		return fmt.Errorf("sandbox resolv_conf %q must be absolute or start with ~/", p)
	}
	if s.DNSCheck != "" && strings.ContainsAny(s.DNSCheck, " /") {
		return fmt.Errorf("sandbox dns_check %q must be a host name", s.DNSCheck)
	}
	return nil
}

// checkDeny validates sandbox deny CIDRs.
func checkDeny(network string, deny []string) error {
	if len(deny) > 0 && network != NetworkPasta && network != "" {
		return fmt.Errorf("sandbox deny needs network %s", NetworkPasta)
	}
	for _, d := range deny {
		if _, err := netip.ParsePrefix(d); err != nil {
			return fmt.Errorf("sandbox deny %q: %w", d, err)
		}
	}
	return nil
}

// profiledConfig and labelRule let Sandbox and Isolation share profile
// lookup, validation and pool-level inheritance (defaults, label rules,
// agent, pool).
type profiledConfig[T any] interface {
	*T
	profileNames() []string
	check(map[string]T) error
}

type labelRule[T any] interface {
	ruleLabels() []string
	ruleValue() *T
}

// walkLevels visits the fragments that make up a pool's sandbox or
// isolation, lowest precedence first: defaults, matching label rules, the
// agent, the pool. Each level's profiles come right before its own fields.
func walkLevels[T any, PT profiledConfig[T], R labelRule[T]](
	p Pool, profiles map[string]T, def PT, rules []R, agentVal, poolVal PT,
	fn func(source string, v *T),
) {
	apply := func(source string, v *T) {
		if v == nil {
			return
		}
		for _, name := range PT(v).profileNames() {
			if pr, ok := profiles[name]; ok {
				fn("profile "+name+" ("+source+")", &pr)
			}
		}
		fn(source, v)
	}
	apply("defaults", def)
	for i, r := range rules {
		if labels := r.ruleLabels(); p.HasLabels(labels) {
			apply(fmt.Sprintf("label rule %d [%s]", i+1, strings.Join(labels, " ")), r.ruleValue())
		}
	}
	apply("agent "+p.Agent, agentVal)
	apply("pool", poolVal)
}

func checkProfileRefs[T any](kind, section string, names []string, profiles map[string]T) error {
	for _, p := range names {
		if _, ok := profiles[p]; !ok {
			return fmt.Errorf("%s profile %q is not in %s", kind, p, section)
		}
	}
	return nil
}

func checkProfiles[T any, PT profiledConfig[T]](c *Config, section string, profiles map[string]T) error {
	for name, s := range profiles {
		if !namePattern.MatchString(name) {
			return fmt.Errorf("%s: %s: name %q must match %s", c.sourceFile(section, name), section, name, namePattern)
		}
		if len(PT(&s).profileNames()) > 0 {
			return fmt.Errorf("%s: %s.%s: a profile cannot name profiles", c.sourceFile(section, name), section, name)
		}
		if err := PT(&s).check(nil); err != nil {
			return fmt.Errorf("%s: %s.%s: %w", c.sourceFile(section, name), section, name, err)
		}
	}
	return nil
}

func checkLabelRulesFor[T any, PT profiledConfig[T], R labelRule[T]](field string, rules []R, profiles map[string]T) error {
	for i, r := range rules {
		if err := checkRuleLabels(r.ruleLabels()); err != nil {
			return fmt.Errorf("%s: defaults.%s[%d]: %w", FileName, field, i, err)
		}
		if err := PT(r.ruleValue()).check(profiles); err != nil {
			return fmt.Errorf("%s: defaults.%s[%d]: %w", FileName, field, i, err)
		}
	}
	return nil
}

func warnUnmatchedRules[R interface{ ruleLabels() []string }](c *Config, field string, rules []R, matches func([]string) bool) {
	for i, r := range rules {
		if labels := r.ruleLabels(); !matches(labels) {
			c.Warnings = append(c.Warnings, fmt.Sprintf("%s: defaults.%s[%d]: no pool has labels %v, the rule applies to nothing", FileName, field, i, labels))
		}
	}
}

// SandboxFor merges the default, label rule, agent and pool sandbox
// settings of pool. An empty Backend means the session is not sandboxed.
func (c *Config) SandboxFor(pool string) Sandbox {
	out, _ := c.mergeSandbox(pool)
	return out
}

// ExplainSandbox is SandboxFor with where each value came from: one entry
// per list item, and for a scalar the level that won (JOB-83).
func (c *Config) ExplainSandbox(pool string) []MergedEntry {
	_, e := c.mergeSandbox(pool)
	return e
}

func (c *Config) mergeSandbox(pool string) (Sandbox, []MergedEntry) {
	p := c.Pools[pool]
	var out Sandbox
	var ex entries
	walkLevels(p, c.SandboxProfiles, c.Defaults.Sandbox, c.Defaults.SandboxByLabel, c.Agents[p.Agent].Sandbox, p.Sandbox, func(source string, s *Sandbox) {
		ex.setStr(&out.Backend, "backend", s.Backend, source)
		ex.setStr(&out.Network, "network", s.Network, source)
		ex.appendList(&out.RO, "ro", s.RO, source)
		ex.appendList(&out.RW, "rw", s.RW, source)
		ex.appendList(&out.Hide, "hide", s.Hide, source)
		ex.appendList(&out.Guidance, "guidance", s.Guidance, source)
		ex.appendList(&out.Deny, "deny", s.Deny, source)
		ex.appendList(&out.EnvKeep, "env_keep", s.EnvKeep, source)
		if s.DNS != nil {
			out.DNS = s.DNS
			ex.set("dns", "forward "+s.DNS.Forward+" host "+s.DNS.Host, source)
		}
		ex.setStr(&out.ResolvConf, "resolv_conf", s.ResolvConf, source)
		ex.setStr(&out.DNSCheck, "dns_check", s.DNSCheck, source)
		for _, dst := range slices.Sorted(maps.Keys(s.Overlay)) {
			o := s.Overlay[dst]
			if out.Overlay == nil {
				out.Overlay = map[string]SandboxOverlay{}
			}
			m := out.Overlay[dst]
			m.Layers = append(slices.Clone(m.Layers), o.Layers...)
			ex.setStr(&m.Mode, "overlay "+dst+" mode", o.Mode, source)
			out.Overlay[dst] = m
			ex.list("overlay "+dst+" layer", o.Layers, source)
		}
	})
	if out.Backend == SandboxNone {
		out.Backend = ""
	}
	if out.Network != NetworkPasta {
		// Deny set on a pasta default and a host pool has nothing to filter,
		// and pasta's DNS settings have no pasta to go to.
		out.Deny = nil
		out.DNS = nil
		out.DNSCheck = ""
		ex.drop("deny", "dns", "dns_check")
	}
	return out, ex.all
}

// MergedEntry is one merged config value and the level that set it: "defaults",
// "label rule 2 [instance:sap]", "agent jcode", "pool", or
// "profile <name> (<level>)" (JOB-83).
type MergedEntry struct {
	Field  string `json:"field"`
	Value  string `json:"value"`
	Source string `json:"source"`
}

// entries collects MergedEntry values while a merge runs. A scalar set again
// takes the later level's source in place.
type entries struct{ all []MergedEntry }

func (e *entries) set(field, value, source string) {
	for i := range e.all {
		if e.all[i].Field == field {
			e.all[i].Value, e.all[i].Source = value, source
			return
		}
	}
	e.all = append(e.all, MergedEntry{field, value, source})
}

func (e *entries) setStr(dst *string, field, value, source string) {
	if value != "" {
		*dst = value
		e.set(field, value, source)
	}
}

func (e *entries) list(field string, values []string, source string) {
	for _, v := range values {
		e.all = append(e.all, MergedEntry{field, v, source})
	}
}

func (e *entries) appendList(dst *[]string, field string, values []string, source string) {
	*dst = append(*dst, values...)
	e.list(field, values, source)
}

func (e *entries) drop(fields ...string) {
	e.all = slices.DeleteFunc(e.all, func(x MergedEntry) bool { return slices.Contains(fields, x.Field) })
}
