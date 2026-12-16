package pack

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// textFiles reads every `*_file` prompt-like field of one config file
// into its inline field (#382). Paths are relative to dir, the declaring
// file's directory. In a pack, vars is non-nil and the content gets pack
// var substitution like inline text; host files stay literal.
type textFiles struct {
	dir, file string
	vars      map[string]any
	// sources records "<key>.<field>" -> the file read, for config show.
	sources map[string][]string
}

// load replaces m[fileField] with the file's content as m[field]. key
// names m in errors. subst false keeps the content literal even in a pack.
func (t textFiles) load(m map[string]any, field, fileField, key string, subst bool) error {
	pf, ok := m[fileField]
	if !ok {
		return nil
	}
	if _, both := m[field]; both {
		return fmt.Errorf("%s: %s: set %s or %s, not both", t.file, key, field, fileField)
	}
	s, ok := pf.(string)
	if !ok || s == "" {
		return fmt.Errorf("%s: %s.%s must be a path", t.file, key, fileField)
	}
	if !filepath.IsAbs(s) {
		s = filepath.Join(t.dir, s)
	}
	b, err := os.ReadFile(s)
	if err != nil {
		return fmt.Errorf("%s: %s.%s: %w", t.file, key, fileField, err)
	}
	delete(m, fileField)
	var text any = string(b)
	if t.vars != nil && (subst || fileField == "prompt_file") {
		// The removed ${name} syntax in a pack's file is an error (#566).
		// Prompt rule files stay literal, so they are not checked.
		if left := leftoverVars(map[string]any{key + "." + fileField: string(b)}, t.file); len(left) > 0 {
			return errors.New(left[0])
		}
	}
	if subst && t.vars != nil {
		if text, err = substitute(text, t.vars, key+"."+fileField); err != nil {
			return fmt.Errorf("%s: %w", t.file, err)
		}
	}
	m[field] = text
	if t.sources != nil {
		t.sources[key+"."+field] = []string{s}
	}
	return nil
}

// resolveTextFiles loads pools.*.prompt_file, workflows.*.steps[].prompt_file,
// triggers.*.ticket.body_file and prompt_rules[].file.
func (ld loader) resolveTextFiles(m map[string]any, t textFiles) error {
	if err := walkMap(mapAt(m, "pools"), func(n string, p map[string]any) error {
		return t.load(p, "prompt", "prompt_file", "pools."+n, true)
	}); err != nil {
		return err
	}
	if err := walkMap(mapAt(m, "workflows"), func(n string, wm map[string]any) error {
		return walkSlice(sliceAt(wm, "steps"), func(i int, sm map[string]any) error {
			// Step prompts keep {{.run var}} references for run start.
			return t.load(sm, "prompt", "prompt_file", fmt.Sprintf("workflows.%s.steps[%d]", n, i), false)
		})
	}); err != nil {
		return err
	}
	if err := walkMap(mapAt(m, "triggers"), func(n string, tm map[string]any) error {
		if tk := mapAt(tm, "ticket"); tk != nil {
			return t.load(tk, "body", "body_file", "triggers."+n+".ticket", true)
		}
		return nil
	}); err != nil {
		return err
	}
	// Escalation chat prompts (#379): pack vars at load, the escalation
	// vars ({{.ticket}}, ...) kept for the controller.
	et := t
	if t.vars != nil {
		et.vars = escalationPassthrough(t.vars, ld.opts.EscalationVars)
	}
	if err := walkMap(escalationBlocks(m), func(n string, e map[string]any) error {
		for _, f := range escalationPrompts {
			if s, ok := e[f].(string); ok && et.vars != nil {
				v, err := substitute(s, et.vars, n+"."+f)
				if err != nil {
					return fmt.Errorf("%s: %w", t.file, err)
				}
				e[f] = v
			}
			if err := et.load(e, f, f+"_file", n, true); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for i, r := range sliceAt(m, "prompt_rules") {
		rm := mapAt(r)
		if rm == nil {
			return fmt.Errorf("%s: prompt_rules[%d] must be a mapping", t.file, i)
		}
		key := fmt.Sprintf("prompt_rules[%d]", i)
		if n, ok := rm["name"].(string); ok && n != "" {
			key = "prompt_rules." + n
		}
		// Rule files stay literal, as before #382.
		if err := t.load(rm, "text", "file", key, false); err != nil {
			return err
		}
	}
	return nil
}

// prefixSources renames a pack layer's text file source keys after
// prefixLayers renamed its entries.
func prefixSources(src map[string][]string, prefix string) map[string][]string {
	out := make(map[string][]string, len(src))
	for k, v := range src {
		section, rest, ok := strings.Cut(k, ".")
		if ok && (section == "prompt_rules" || isMergedSection(section)) {
			k = section + "." + prefix + rest
		}
		out[k] = v
	}
	return out
}
