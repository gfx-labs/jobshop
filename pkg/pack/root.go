package pack

import (
	"fmt"
	"path/filepath"
)

// loadRoot keeps the composition file unprefixed; its children are
// ordinary pack instances with their own vars and prefixes.
func (ld loader) loadRoot(path, dir string, rewrite func(string) string) ([]layer, error) {
	if path == "" {
		return nil, nil
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(dir, path)
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, packErr(err)
	}
	if rewrite != nil {
		path = rewrite(path)
	}
	if filepath.Ext(path) != ".cue" {
		return nil, packErr(fmt.Errorf("%s: packs must use CUE; migrate to %s (see docs/configuration/migration.md)", path, FileName))
	}
	layers, err := ld.loadCUE(path)
	if err != nil {
		return nil, packErr(err)
	}
	return layers, nil
}
