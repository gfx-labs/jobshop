package config

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/goccy/go-yaml"

	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/pack/tmpl"
)

// packFile is the schema of the mergeable work sections exported by CUE.
type packFile struct {
	Agents      map[string]Agent    `yaml:"agents"`
	Pools       map[string]Pool     `yaml:"pools"`
	Triggers    map[string]Trigger  `yaml:"triggers"`
	Workflows   map[string]Workflow `yaml:"workflows"`
	PromptRules []PromptRule        `yaml:"prompt_rules"`
	Hooks       []Hook              `yaml:"hooks"`
	Escalation  *EscalationChat     `yaml:"escalation"`
	// Learnings.Kinds are appended to the host's (#524).
	Learnings *LearningsConfig `yaml:"learnings"`
	// SandboxProfiles merge per name like pools (#625).
	SandboxProfiles map[string]Sandbox `yaml:"sandbox_profiles"`
	// IsolationProfiles merge per name like pools (JOB-83).
	IsolationProfiles map[string]Isolation `yaml:"isolation_profiles"`
}

// rootPackFile adds shared work definitions to the reusable pack schema.
type rootPackFile struct {
	Work           packFile            `yaml:",inline"`
	DefaultProject string              `yaml:"default_project"`
	Projects       map[string]Project  `yaml:"projects"`
	Resources      map[string]Resource `yaml:"resources"`
	MetaPacks      []string            `yaml:"meta_packs"`
}

// checkPackLayer decodes one pack file's content strictly, so an unknown
// key fails at that file. It is pack.Options.CheckLayer.
func checkPackLayer(m map[string]any, root bool) error {
	b, err := yaml.Marshal(m)
	if err != nil {
		return err
	}
	var schema any = &packFile{}
	if root {
		schema = &rootPackFile{}
	}
	return yaml.UnmarshalWithOptions(b, schema, yaml.Strict())
}

// lateVars are the template vars filled after load, so a pack's text keeps
// them as references instead of failing on a missing var: a trigger's check
// output, its event fields and a scan finding's signal, subject and detail.
func lateVars() map[string]any {
	event := map[string]any{}
	for _, f := range EventFields {
		event[f] = pack.Placeholder(EventVar + "." + f)
	}
	vars := map[string]any{CheckOutputVar: pack.Placeholder(CheckOutputVar), EventVar: event}
	for _, name := range ScanVars {
		vars[name] = pack.Placeholder(name)
	}
	return vars
}

func packOptions() pack.Options {
	return pack.Options{
		CheckLayer:     checkPackLayer,
		LateVars:       lateVars(),
		EscalationVars: EscalationVars,
	}
}

// LoadFile resolves the service file's root pack and its reusable packs.
// Named instances merge in name order, then the root pack, then service overrides.
func LoadFile(path string) (*Config, error) {
	return LoadFileWith(path, nil)
}

// LoadFileWith is LoadFile with the root pack path passed through
// rewrite (nil keeps them). `jobshop config check` uses it to load
// the host's config against another checkout's packs before a deploy
// switches to it (#261).
func LoadFileWith(path string, rewrite func(string) string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseFile(path, b, rewrite)
}

func parseFile(path string, b []byte, rewrite func(string) string) (*Config, error) {
	name := filepath.Base(path)
	dir := filepath.Dir(path)
	top, err := pack.DecodeMap(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	watched := []string{path}
	if list, ok := top[IncludeKey].([]any); ok {
		for _, e := range list {
			if p, ok := e.(string); ok && p != "" {
				if !filepath.IsAbs(p) {
					p = filepath.Join(dir, p)
				}
				watched = append(watched, p)
			}
		}
	}
	if top, err = applyIncludes(top, dir, name); err != nil {
		return nil, err
	}
	res, err := pack.Assemble(pack.Input{Path: path, Top: top, Watch: watched, Rewrite: rewrite}, packOptions())
	if err != nil {
		return nil, err
	}
	c, err := parse(res.Document, res.Sources)
	if err != nil {
		// Validation errors name the files that set the entry; one naming
		// a pack file is the pack's.
		return nil, res.Blame(err)
	}
	c.Pack = res.Pack
	c.Instances = res.Instances
	c.addInstanceLabels()
	// Label rules match the instance labels just added, so the merged
	// sandboxes can only be checked now.
	if err := c.checkSandboxes(); err != nil {
		return nil, res.Blame(err)
	}
	watch := res.Watch
	if err := c.checkHookPrograms(&watch); err != nil {
		return nil, err
	}
	slices.Sort(watch.Files)
	c.Watch = watch
	c.Warnings = append(res.Warnings, c.Warnings...)
	return c, nil
}

// CheckInstancePool rejects pool for a step of workflow when another packs
// entry declares the pool and the workflow's own entry does not (#880).
func (c *Config) CheckInstancePool(workflow, pool string) error {
	return pack.CheckInstancePool(c.Instances, workflow, pool)
}

// ScriptEntry is one configured Starlark entry and the number of
// positional arguments its host passes.
type ScriptEntry struct {
	Entry      string
	Positional int
}

// ScriptEntries lists every configured Starlark entry, empty ones
// included, so callers share one inventory of callbacks and handlers.
func (c *Config) ScriptEntries() []ScriptEntry {
	var out []ScriptEntry
	for _, w := range c.Workflows {
		out = append(out, ScriptEntry{w.OnStart, 1}, ScriptEntry{w.OnStepCompleted, 2})
	}
	for _, tr := range c.Triggers {
		out = append(out, ScriptEntry{tr.Handler, 2})
		for _, s := range tr.When.Scan {
			out = append(out, ScriptEntry{s.Script, 1})
		}
	}
	for _, h := range c.Hooks {
		out = append(out, ScriptEntry{h.Handler, 2})
	}
	return out
}

// Config values such as step titles, check commands and escalation prompts
// are Go templates (#383) rendered with the language pack loading uses. The
// helpers below are the only template entry points config keeps.

// Fill renders the Go template s from vars. A missing var is an error.
func Fill(s string, vars map[string]any) (string, error) {
	return tmpl.Render(s, vars)
}

// refs returns the var names s references.
func refs(s string) ([]string, error) {
	return tmpl.Vars(s)
}

// placeholder is the reference to var name, as it reads in an error.
func placeholder(name string) string {
	return pack.Placeholder(name)
}
