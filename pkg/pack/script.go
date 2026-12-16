package pack

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// resolveScriptEntries preserves function names while making script paths
// independent of the controller's working directory.
func resolveScriptEntries(m map[string]any, dir, file string, sources map[string][]string) error {
	if err := walkMap(mapAt(m, "workflows"), func(name string, entry map[string]any) error {
		for _, field := range []string{"on_start", "on_step_completed"} {
			if err := resolveScriptEntry(entry, field, dir, file, "workflows."+name+"."+field, sources); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := walkMap(mapAt(m, "triggers"), func(name string, entry map[string]any) error {
		if err := resolveScriptEntry(entry, "handler", dir, file, "triggers."+name+".handler", sources); err != nil {
			return err
		}
		return walkSlice(sliceAt(entry, "when", "scan"), func(i int, sig map[string]any) error {
			return resolveScriptEntry(sig, "script", dir, file, "triggers."+name+".when.scan."+strconv.Itoa(i)+".script", nil)
		})
	}); err != nil {
		return err
	}
	// Hooks are an appended list: their sources are not keyed by name.
	return walkSlice(sliceAt(m, "hooks"), func(i int, entry map[string]any) error {
		return resolveScriptEntry(entry, "handler", dir, file, "hooks."+strconv.Itoa(i)+".handler", nil)
	})
}

func resolveScriptEntry(entry map[string]any, field, dir, file, key string, sources map[string][]string) error {
	raw, ok := entry[field].(string)
	if !ok || raw == "" {
		return nil
	}
	path, fn, ok := strings.Cut(raw, ":")
	if !ok || path == "" || fn == "" || strings.Contains(fn, ":") {
		return fmt.Errorf("%s: %s: expected file.star:function", file, key)
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(dir, path)
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return fmt.Errorf("%s: %s: %w", file, key, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("%s: %s: %w", file, key, err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s: %s: script must be a regular file", file, key)
	}
	entry[field] = path + ":" + fn
	if sources != nil {
		sources[key] = []string{path}
		if target, err := filepath.EvalSymlinks(path); err == nil && target != path {
			sources[key] = append(sources[key], target)
		}
	}
	return nil
}
