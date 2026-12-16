package pack

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/goccy/go-yaml"

	"github.com/gfx-labs/jobshop/pkg/pack/tmpl"
)

// mergedSections are the top-level keys packs contribute to. Their
// entries merge per key, and inside an entry per field.
var mergedSections = []string{"agents", "pools", "triggers", "workflows", "sandbox_profiles", "isolation_profiles", "projects", "resources"}

func isMergedSection(k string) bool {
	return slices.Contains(mergedSections, k)
}

// DecodeMap decodes a YAML mapping. An empty document is an empty map.
func DecodeMap(b []byte) (map[string]any, error) {
	m := map[string]any{}
	if len(bytes.TrimSpace(b)) == 0 {
		return m, nil
	}
	if err := yaml.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	if m == nil {
		m = map[string]any{}
	}
	return m, nil
}

// substitute renders Go templates in string values. A string that is
// exactly one reference takes the var's value with its type, so numbers
// stay numbers.
func substitute(v any, vars map[string]any, key string) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			r, err := substitute(e, vars, joinKey(key, k))
			if err != nil {
				return nil, err
			}
			x[k] = r
		}
		return x, nil
	case []any:
		for i, e := range x {
			r, err := substitute(e, vars, fmt.Sprintf("%s[%d]", key, i))
			if err != nil {
				return nil, err
			}
			x[i] = r
		}
		return x, nil
	case string:
		r, err := tmpl.Value(x, vars)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		return r, nil
	}
	return v, nil
}

func joinKey(a, b string) string {
	if a == "" {
		return b
	}
	return a + "." + b
}

func mergeLayer(dst map[string]any, l layer, sources map[string][]string) {
	declared := sources
	if len(l.entrySources) > 0 {
		declared = map[string][]string{}
	}
	mergeInto(dst, l.m, l.file, declared)
	if len(l.entrySources) > 0 {
		for key, files := range declared {
			if cueFiles := l.entrySources[key]; len(cueFiles) > 0 {
				files = cueFiles
			}
			sources[key] = append(sources[key], files...)
		}
	}
	for key, files := range l.textSources {
		sources[key] = files
	}
}

func mapAt(v any, keys ...string) map[string]any {
	m, ok := v.(map[string]any)
	for _, k := range keys {
		if !ok || m == nil {
			return nil
		}
		m, ok = m[k].(map[string]any)
	}
	return m
}

func sliceAt(v any, keys ...string) []any {
	if len(keys) == 0 {
		s, _ := v.([]any)
		return s
	}
	s, _ := mapAt(v, keys[:len(keys)-1]...)[keys[len(keys)-1]].([]any)
	return s
}

func walkMap(m map[string]any, fn func(name string, entry map[string]any) error) error {
	for _, name := range slices.Sorted(maps.Keys(m)) {
		if entry := mapAt(m[name]); entry != nil {
			if err := fn(name, entry); err != nil {
				return err
			}
		}
	}
	return nil
}

func walkSlice(s []any, fn func(i int, item map[string]any) error) error {
	for i, raw := range s {
		if item := mapAt(raw); item != nil {
			if err := fn(i, item); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendSlice(dst map[string]any, key string, src any) []any {
	add, _ := src.([]any)
	old, _ := dst[key].([]any)
	dst[key] = append(slices.Clone(old), add...)
	return add
}

// mergeInto applies src over dst. In the merged sections each entry merges
// recursively: maps merge per key, other values (lists, scalars) replace.
// Other top-level keys replace. sources records which files set each
// section entry, as "section.name".
func mergeInto(dst, src map[string]any, file string, sources map[string][]string) {
	for k, v := range src {
		switch k {
		case "hooks":
			// Appended like prompt_rules: a pack adds guardrails and cannot
			// drop the host's or another pack's (#249).
			appendSlice(dst, k, v)
		case "learnings":
			// learnings.kinds is appended like prompt_rules: a pack adds
			// the kinds it records (#524). Other keys replace.
			out := maps.Clone(mapAt(dst[k]))
			if out == nil {
				out = map[string]any{}
			}
			for sk, sv := range mapAt(v) {
				if sk == "kinds" {
					appendSlice(out, sk, sv)
					continue
				}
				out[sk] = sv
			}
			dst[k] = out
		case "prompt_rules":
			// Appended, not replaced: a later file adds rules and cannot
			// drop earlier ones. Duplicate names fail validation.
			for _, r := range appendSlice(dst, k, v) {
				if n, ok := mapAt(r)["name"].(string); ok && n != "" {
					key := "prompt_rules." + n
					sources[key] = append(sources[key], file)
				}
			}
		default:
			if !isMergedSection(k) {
				dst[k] = v
				if k == "default_project" {
					sources[k+"."] = append(sources[k+"."], file)
				}
				continue
			}
			sm := mapAt(v)
			if sm == nil {
				dst[k] = v
				continue
			}
			dm := mapAt(dst[k])
			if dm == nil {
				dm = map[string]any{}
				dst[k] = dm
			}
			for name, entry := range sm {
				merged := MergeValue(dm[name], entry)
				if k == "pools" || k == "agents" {
					unionListField(merged, dm[name], entry, "sandbox", "profiles")
					unionListField(merged, dm[name], entry, "isolation", "profiles")
				}
				if k == "pools" {
					unionListField(merged, dm[name], entry, "labels")
				}
				dm[name] = merged
				key := k + "." + name
				sources[key] = append(sources[key], file)
			}
		}
	}
}

// unionListField sets the list at path in out to the deduplicated union of
// old's and v's lists at that path (JOB-81, JOB-83), keeping non-string
// items for the typed decode to reject.
func unionListField(out, old, v any, path ...string) {
	var all []any
	seen := map[string]bool{}
	for _, e := range []any{old, v} {
		for _, item := range sliceAt(e, path...) {
			if s, ok := item.(string); ok {
				if seen[s] {
					continue
				}
				seen[s] = true
			}
			all = append(all, item)
		}
	}
	if len(all) == 0 {
		return
	}
	if dst := mapAt(out, path[:len(path)-1]...); dst != nil {
		dst[path[len(path)-1]] = all
	}
}

// MergeValue merges two decoded YAML values: maps merge per key and
// recursively, anything else is replaced by v. The service file uses it for
// its includes, the same rule packs use for an entry.
func MergeValue(old, v any) any {
	om, ok1 := old.(map[string]any)
	nm, ok2 := v.(map[string]any)
	if !ok1 || !ok2 {
		return v
	}
	out := make(map[string]any, len(om)+len(nm))
	for k, e := range om {
		out[k] = e
	}
	for k, e := range nm {
		out[k] = MergeValue(om[k], e)
	}
	return out
}
