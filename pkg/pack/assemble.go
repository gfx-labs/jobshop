package pack

import (
	"fmt"
	"maps"
	"path/filepath"
	"strings"

	"github.com/goccy/go-yaml"
)

// Input is the service file as the caller read it.
type Input struct {
	// Path is the service file. Its directory, after
	// following links (#532), is what relative pack paths resolve against.
	Path string
	// Top is the service file's document with its includes already
	// applied. Assemble consumes it.
	Top map[string]any
	// Watch lists files the caller read (the service file and its
	// includes), so the result watches them too.
	Watch []string
	// Rewrite passes the root pack path through before it is read
	// (nil keeps it). `jobshop config check` uses it to load the host's
	// config against another checkout's packs before a deploy switches to
	// it (#261).
	Rewrite func(string) string
}

// Options are the facts of the service configuration that assembly needs,
// passed as data so this package does not import the configuration types.
type Options struct {
	// CheckLayer strictly decodes one pack file's merged-section content
	// (root is true for the root pack, which also carries projects and
	// resources) and returns the first schema error. It is how an unknown
	// key in a pack fails at that pack's file instead of in the merged
	// document.
	CheckLayer func(layer map[string]any, root bool) error
	// LateVars are template vars filled after load (a trigger's check
	// output, its event, scan findings). A pack's own text sees them as
	// the references they will be rendered from, not as missing vars.
	LateVars map[string]any
	// EscalationVars are the vars an escalation chat's first message is
	// rendered with at run time. Escalation prompts keep them and take
	// the pack vars at load.
	EscalationVars []string
}

// Result is the assembled document and what is known about where it came
// from. Document is YAML for the caller to decode and validate.
type Result struct {
	Document []byte
	// Sources maps "<section>.<name>" (and "<section>.<name>.<field>" for
	// a *_file field) to the files that set it.
	Sources map[string][]string
	// Pack is the root pack file named by the service file's pack key.
	Pack string
	// Instances are the named instances exported by the root CUE pack.
	Instances []Instance
	// Warnings are compatibility diagnostics for the operator.
	Warnings []string
	// Watch is what a config watcher follows. The caller may add files it
	// read later with Watch.AddFile.
	Watch WatchPaths

	rootLayers []layer
}

// Blame marks err as a pack error when it names a pack file, so the
// controller keeps its last good config instead of exiting (#227). An
// error that names only the service file is returned as is.
func (r *Result) Blame(err error) error {
	for _, l := range r.rootLayers {
		if strings.Contains(err.Error(), l.file) {
			return packErr(err)
		}
		for _, files := range l.entrySources {
			for _, file := range files {
				if strings.Contains(err.Error(), file) {
					return packErr(err)
				}
			}
		}
	}
	return err
}

// loader holds the caller's options for one assembly.
type loader struct{ opts Options }

// lateVars returns a copy of the late-filled placeholders, to add a pack's
// own vars to.
func (ld loader) lateVars() map[string]any {
	out := make(map[string]any, len(ld.opts.LateVars))
	maps.Copy(out, ld.opts.LateVars)
	return out
}

// Assemble resolves the service file's root CUE pack. Named instances merge
// in name order, then the root pack, then the service file's own definitions.
func Assemble(in Input, opts Options) (*Result, error) {
	ld := loader{opts}
	path, top := in.Path, in.Top
	name := filepath.Base(path)
	watch := &WatchPaths{}
	for _, f := range in.Watch {
		watch.AddFile(f)
	}
	// Includes name host files next to the root's jobshop.yaml; packs and
	// prompt files live with the config, which may be a link into a
	// checkout (#532).
	dir := FileDir(path)
	if _, legacy := top["packs"]; legacy {
		return nil, fmt.Errorf("%s: service packs lists are no longer supported; move instances to a named packs mapping in %s and set pack: %s (see docs/configuration/migration.md)", name, FileName, FileName)
	}
	var root string
	if raw, exists := top["pack"]; exists {
		var ok bool
		if root, ok = raw.(string); !ok || root == "" {
			return nil, fmt.Errorf("%s: pack: CUE file path is required", name)
		}
		if filepath.Ext(root) != ".cue" {
			return nil, fmt.Errorf("%s: pack: %q is not a CUE file; migrate to pack: %s (see docs/configuration/migration.md)", name, root, FileName)
		}
	}
	merged := map[string]any{}
	sources := map[string][]string{}
	var instances []Instance
	var warnings []string
	if root != "" {
		var legacy []string
		for _, key := range []string{"default_project", "projects", "agents", "resources", "pools", "triggers", "workflows", "prompt_rules", "hooks", "escalation", "learnings", "desk_commands", "sandbox_profiles", "isolation_profiles", "meta_packs"} {
			if _, ok := top[key]; ok {
				legacy = append(legacy, key)
			}
		}
		if len(legacy) > 0 {
			warnings = append(warnings, fmt.Sprintf("%s: move work definitions (%s) to %s; service work definitions are deprecated", name, strings.Join(legacy, ", "), root))
		}
	}
	rootLayers, err := ld.loadRoot(root, dir, in.Rewrite)
	if err != nil {
		return nil, err
	}
	for _, l := range rootLayers {
		// Watch only the root file and its text files, not the entire checkout.
		watch.AddFile(l.file)
		if target, err := filepath.EvalSymlinks(l.file); err == nil {
			watch.AddFile(target)
		}
		mergeLayer(merged, l, sources)
		instances = append(instances, l.instances...)
		for _, file := range l.watch.Files {
			watch.AddFile(file)
		}
		for _, d := range l.watch.CUEDirs {
			watch.addCUEDir(d)
		}
	}
	delete(top, "pack")
	if err := setPackVars(top, nil, name); err != nil {
		return nil, err
	}
	if err := ld.resolveTextFiles(top, textFiles{dir: dir, file: name, sources: sources}); err != nil {
		return nil, err
	}
	if err := resolveScriptEntries(top, dir, name, sources); err != nil {
		return nil, err
	}
	mergeInto(merged, top, path, sources)
	out, err := yaml.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	// Track text and script assets without watching entire pack directories.
	for _, files := range sources {
		for _, f := range files {
			if filepath.IsAbs(f) {
				watch.AddFile(f)
			}
		}
	}
	return &Result{
		Document: out, Sources: sources, Pack: root,
		Instances: instances, Warnings: warnings, Watch: *watch,
		rootLayers: rootLayers,
	}, nil
}

func (ld loader) checkLayer(m map[string]any, root bool) error {
	if ld.opts.CheckLayer == nil {
		return nil
	}
	return ld.opts.CheckLayer(m, root)
}

// setPackVars records the declaring pack's vars on each workflow it
// declares, and rejects a user-set pack_vars.
func setPackVars(m map[string]any, vars map[string]any, file string) error {
	wfs, _ := m["workflows"].(map[string]any)
	for name, w := range wfs {
		wm, _ := w.(map[string]any)
		if wm == nil {
			continue
		}
		if _, ok := wm["pack_vars"]; ok {
			return fmt.Errorf("%s: workflows.%s: pack_vars is set by the loader", file, name)
		}
		if vars != nil {
			wm["pack_vars"] = vars
		}
	}
	return nil
}

// escalationPrompts are the inline prompt fields of an escalation block.
var escalationPrompts = []string{"prompt", "pool_prompt", "hold_prompt"}

// escalationPassthrough returns vars plus each escalation var mapped to
// its own reference, so pack substitution leaves them for the controller.
// Escalation vars win over pack vars of the same name.
func escalationPassthrough(vars map[string]any, escalation []string) map[string]any {
	out := make(map[string]any, len(vars)+len(escalation))
	maps.Copy(out, vars)
	for _, k := range escalation {
		out[k] = Placeholder(k)
	}
	return out
}

// escalationBlocks returns the raw escalation maps of m: the top-level
// escalation block and each workflow's escalate block.
func escalationBlocks(m map[string]any) map[string]any {
	out := map[string]any{}
	if e, ok := m["escalation"].(map[string]any); ok {
		out["escalation"] = e
	}
	wfs, _ := m["workflows"].(map[string]any)
	for n, w := range wfs {
		wm, _ := w.(map[string]any)
		if e, ok := wm["escalate"].(map[string]any); ok {
			out["workflows."+n+".escalate"] = e
		}
	}
	return out
}
