package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/goccy/go-yaml/ast"
)

// Attention configures the attention view: what waits on a human.
type Attention struct {
	// ResourceWait lists a step waiting on a full resource longer than
	// this Go duration (#408). Empty: not listed.
	ResourceWait string `yaml:"resource_wait"`
	// OrphanAge lists an open ticket no pool will claim (no pool, or a
	// pool not in the config) once it is older than this Go duration
	// (#495). Default 72h; "off" disables it.
	OrphanAge string `yaml:"orphan_age"`
	// Prestart starts an item's resolving chat when it enters attention,
	// so a click in Desk attaches to a session that already answered
	// (#606). Default true when PrestartPool resolves to a chat pool.
	Prestart *bool `yaml:"prestart"`
	// PrestartPool is the chat pool pre-started and clicked attention
	// chats run in. Default "operator" when that pool is a chat pool.
	PrestartPool string `yaml:"prestart_pool"`
	// PrestartMax caps pre-started chats open at once; items past it
	// start on click. Default 4.
	PrestartMax int `yaml:"prestart_max"`
}

// DefaultPrestartMax is attention.prestart_max when unset.
const DefaultPrestartMax = 4

// AttentionChatPool is the pool attention chats run in, "" when none:
// prestart_pool, else operator when it is a chat pool.
func (c *Config) AttentionChatPool() string {
	if c.Attention.PrestartPool != "" {
		return c.Attention.PrestartPool
	}
	if p, ok := c.Pools["operator"]; ok && p.Chat() {
		return "operator"
	}
	return ""
}

// PrestartOn reports whether attention chats are pre-started.
func (c *Config) PrestartOn() bool {
	if c.Attention.Prestart != nil && !*c.Attention.Prestart {
		return false
	}
	return c.AttentionChatPool() != ""
}

// PrestartLimit is attention.prestart_max with its default.
func (a Attention) PrestartLimit() int {
	if a.PrestartMax > 0 {
		return a.PrestartMax
	}
	return DefaultPrestartMax
}

// DefaultOrphanAge is attention.orphan_age when unset.
const DefaultOrphanAge = 72 * time.Hour

// OrphanAgeDuration is attention.orphan_age, 0 when off.
func (a Attention) OrphanAgeDuration() time.Duration {
	if a.OrphanAge == "off" {
		return 0
	}
	return Duration(a.OrphanAge, DefaultOrphanAge)
}

// Disabled names the pools, workflows and triggers set enabled: false
// (JOB-24), sorted.
type Disabled struct {
	Pools     []string `json:"pools,omitempty"`
	Workflows []string `json:"workflows,omitempty"`
	Triggers  []string `json:"triggers,omitempty"`
}

// on reports an enabled field: absent is on.
func on(b *bool) bool { return b == nil || *b }

// dropDisabled runs after every entry, disabled or not, passed
// validation, so a disabled entry does not rot. A live entry that needs a
// disabled one is an error naming both; then the disabled entries leave
// the live maps, so no trigger fires, no run starts and no pool spawns
// sessions for them.
func (c *Config) dropDisabled(src func(section, name string) string) error {
	offPool := func(p string) bool {
		pl, ok := c.Pools[p]
		return ok && !on(pl.Enabled)
	}
	offWorkflow := func(w string) bool {
		wf, ok := c.Workflows[w]
		return ok && !on(wf.Enabled)
	}
	for _, name := range slices.Sorted(maps.Keys(c.Triggers)) {
		tr := c.Triggers[name]
		if !on(tr.Enabled) {
			continue
		}
		where := fmt.Sprintf("%s: trigger %s", src("triggers", name), name)
		if p := tr.When.Pool; p != "" && offPool(p) {
			return fmt.Errorf("%s: when: pool %s is disabled", where, p)
		}
		if tr.Ticket != nil && tr.Ticket.Pool != "" && offPool(tr.Ticket.Pool) {
			return fmt.Errorf("%s: ticket: pool %s is disabled", where, tr.Ticket.Pool)
		}
		if tr.Run != nil && offWorkflow(tr.Run.Workflow) {
			return fmt.Errorf("%s: run: workflow %s is disabled", where, tr.Run.Workflow)
		}
		for _, s := range tr.When.Scan {
			if s.Start != "" && offWorkflow(s.Start) {
				return fmt.Errorf("%s: when.scan: %s start: workflow %s is disabled", where, s.Signal, s.Start)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Workflows)) {
		w := c.Workflows[name]
		if !on(w.Enabled) {
			continue
		}
		where := fmt.Sprintf("%s: workflow %s", src("workflows", name), name)
		for _, s := range w.Steps {
			if s.Pool == "" {
				continue
			}
			// A pool naming a run var is checked at run start (ResolvePool).
			if p, err := w.Render(s.Pool, w.PackVars); err == nil && offPool(p) {
				return fmt.Errorf("%s: step %s: pool %s is disabled", where, s.ID, p)
			}
		}
		if offPool(w.EscalatePool) {
			return fmt.Errorf("%s: escalate_pool %s is disabled", where, w.EscalatePool)
		}
		if w.Escalate != nil && offPool(w.Escalate.ChatPool) {
			return fmt.Errorf("%s: escalate: chat_pool %s is disabled", where, w.Escalate.ChatPool)
		}
	}
	for i, h := range c.Hooks {
		for _, p := range h.Pools {
			if offPool(p) {
				return fmt.Errorf("%s: hooks[%d]: pool %s is disabled", FileName, i, p)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Gateway)) {
		if p := c.Gateway[name].Pool; offPool(p) {
			return fmt.Errorf("%s: gateway %s: pool %s is disabled", FileName, name, p)
		}
	}
	if c.Escalation != nil && offPool(c.Escalation.ChatPool) {
		return fmt.Errorf("%s: escalation: chat_pool %s is disabled", FileName, c.Escalation.ChatPool)
	}
	if p := c.Attention.PrestartPool; offPool(p) {
		return fmt.Errorf("%s: attention.prestart_pool %s is disabled", FileName, p)
	}
	c.Disabled = Disabled{
		Pools:     pruneDisabled(c.Pools, func(p Pool) *bool { return p.Enabled }),
		Workflows: pruneDisabled(c.Workflows, func(w Workflow) *bool { return w.Enabled }),
		Triggers:  pruneDisabled(c.Triggers, func(t Trigger) *bool { return t.Enabled }),
	}
	return nil
}

func pruneDisabled[T any](m map[string]T, enabled func(T) *bool) []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(m)) {
		if !on(enabled(m[name])) {
			out = append(out, name)
			delete(m, name)
		}
	}
	return out
}

// maxLabelLen bounds one pool label.
const maxLabelLen = 64

// checkLabels rejects labels that cannot be a filter key or value: empty,
// padded, or containing whitespace or a comma (the CLI and Desk filters
// split on it).
func checkLabels(labels []string) error {
	for _, l := range labels {
		switch {
		case l == "":
			return fmt.Errorf("label must not be empty")
		case len(l) > maxLabelLen:
			return fmt.Errorf("label %q is longer than %d", l, maxLabelLen)
		case strings.ContainsAny(l, " \t\r\n,"):
			return fmt.Errorf("label %q must not contain whitespace or a comma", l)
		}
	}
	return nil
}

// HasLabels reports whether the pool carries every wanted label. k=v
// matches the label k:v.
func (p Pool) HasLabels(want []string) bool {
	for _, w := range want {
		if !slices.Contains(p.Labels, w) && !slices.Contains(p.Labels, strings.Replace(w, "=", ":", 1)) {
			return false
		}
	}
	return true
}

// addInstanceLabels adds each packs entry's labels to its pools, after the
// pack and host files are merged, and sorts and dedupes every pool's
// labels so the RPC order is stable.
func (c *Config) addInstanceLabels() {
	for _, in := range c.Instances {
		if in.PoolsFrom != "" {
			continue // the pools are another entry's (JOB-207), labeled by it
		}
		add := in.Labels()
		for _, name := range in.Pools {
			p, ok := c.Pools[name]
			if !ok {
				continue // disabled or dropped
			}
			p.Labels = append(slices.Clone(p.Labels), add...)
			c.Pools[name] = p
		}
	}
	for name, p := range c.Pools {
		if len(p.Labels) == 0 {
			continue
		}
		labels := slices.Clone(p.Labels)
		slices.Sort(labels)
		p.Labels = slices.Compact(labels)
		c.Pools[name] = p
	}
}

func astUnwrap(n ast.Node) ast.Node {
	for {
		switch v := n.(type) {
		case *ast.AnchorNode:
			n = v.Value
		case *ast.AliasNode:
			n = v.Value
		default:
			return n
		}
	}
}

func astKeyName(n ast.Node) string {
	if s, ok := astUnwrap(n).(*ast.StringNode); ok {
		return s.Value
	}
	return n.String()
}

func astField(n ast.Node, key string) ast.Node {
	m, ok := astUnwrap(n).(*ast.MappingNode)
	if !ok {
		return nil
	}
	for _, kv := range m.Values {
		if astKeyName(kv.Key) == key {
			return kv.Value
		}
	}
	return nil
}

// checkRawPoolLabels rejects a pool label that is not a YAML string. The
// typed decode would accept 1 as "1"; a label is a name, so a number is
// most likely a mistake.
func checkRawPoolLabels(node ast.Node, src func(section, name string) string) error {
	pools, ok := astUnwrap(astField(node, "pools")).(*ast.MappingNode)
	if !ok {
		return nil
	}
	for _, entry := range pools.Values {
		name := astKeyName(entry.Key)
		raw := astUnwrap(astField(entry.Value, "labels"))
		if raw == nil || raw.Type() == ast.NullType {
			continue
		}
		seq, ok := raw.(*ast.SequenceNode)
		if !ok {
			return fmt.Errorf("%s: pool %s: labels must be a list of strings", src("pools", name), name)
		}
		for _, item := range seq.Values {
			if v := astUnwrap(item); v.Type() != ast.StringType {
				return fmt.Errorf("%s: pool %s: labels must be strings, got %s", src("pools", name), name, v.String())
			}
		}
	}
	return nil
}
