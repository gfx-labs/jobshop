// Package pack assembles the work definitions of a service: a root CUE pack,
// its named instances, text assets, prefixing, merging and source attribution. It
// reads files and returns the merged YAML document, the instances, the
// sources and the paths to watch. It does not know the service
// configuration types: the caller passes the few facts it needs in Options
// and decodes the result itself (JOB-172).
package pack

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// FileName is the file in a pack directory that declares its pools,
// agents and triggers.
const FileName = "pack.cue"

// ErrPack marks a load error in a pack, not in the host's own config. A
// live pack can need a newer binary than the one running (#227); the
// controller then keeps its last good config instead of exiting.
var ErrPack = errors.New("pack error")

// packErr wraps err as ErrPack, keeping its message.
func packErr(err error) error { return packError{err} }

type packError struct{ err error }

func (e packError) Error() string   { return e.err.Error() }
func (e packError) Unwrap() []error { return []error{e.err, ErrPack} }

// Marked wraps err as ErrPack for a caller that validates pack content
// itself, such as hook programs.
func Marked(err error) error { return packErr(err) }

// NamePattern is the charset of names a pack declares and of instance names.
// A prefix stays within it so a prefixed name is still a valid name.
var NamePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

// prefixPattern keeps prefixed names within NamePattern's charset.
var prefixPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,15}$`)

// ValidPrefix reports whether s is acceptable as an instance prefix.
func ValidPrefix(s string) bool { return prefixPattern.MatchString(s) }

// PrefixVar names the conventional instance prefix var used by CUE packs.
const PrefixVar = "pack_prefix"

// PoolPrefixVar is the prefix the instance's pools carry, or the owner's
// prefix with pools_from. Prompts name pools with it (--pool {{.pool_prefix}}dev).
const PoolPrefixVar = "pool_prefix"

// layer is one CUE instance's or root pack's contribution.
type layer struct {
	file string
	m    map[string]any
	vars map[string]any // the instance's concrete CUE vars
	// textSources maps "<entry>.<field>" to the file a *_file field read.
	textSources  map[string][]string
	entrySources map[string][]string
	watch        WatchPaths
	instances    []Instance
}

// Instance is one entry of the root pack's named packs mapping as loaded: what
// an operator session reads to handle each repo or team the host serves
// (#248).
type Instance struct {
	Path   string `json:"path"`
	Prefix string `json:"prefix,omitempty"`
	// Vars are the concrete vars exported by the CUE instance.
	Vars      map[string]any `json:"vars"`
	Pools     []string       `json:"pools"`
	Workflows []string       `json:"workflows"`
	Triggers  []string       `json:"triggers"`
	// PoolsFrom names the packs entry whose pools this one uses (JOB-207);
	// PoolPrefix is that entry's prefix, which those pools carry. Pools
	// then lists the shared pools.
	PoolsFrom  string `json:"pools_from,omitempty"`
	PoolPrefix string `json:"pool_prefix,omitempty"`
}

// summarize records the concrete CUE instance after prefixing.
func summarize(path, prefix string, l layer) Instance {
	names := func(section string) []string {
		entries, _ := l.m[section].(map[string]any)
		return sortedKeys(entries)
	}
	return Instance{
		Path: path, Prefix: prefix, Vars: maps.Clone(l.vars),
		Pools: names("pools"), Workflows: names("workflows"), Triggers: names("triggers"),
	}
}

// Labels are the labels an instance gives every pool it declares:
// instance:<name> from the entry's prefix (or the pack's name without
// one) and pack:<pack> (JOB-81).
func (in Instance) Labels() []string {
	return []string{"instance:" + in.name(), "pack:" + filepath.Base(in.Path)}
}

// name is the instance label's name: the prefix without a trailing "-" or
// "_", or the pack directory's name.
func (in Instance) name() string {
	if inst := strings.Trim(in.Prefix, "-_"); inst != "" {
		return inst
	}
	return filepath.Base(in.Path)
}

// CheckInstancePool rejects pool for a step of workflow when another
// instance declares the pool and the workflow's own instance does not: a
// prefixed instance's run routed to the unprefixed instance's dev pool
// would work the wrong repo (#880). Host pools and workflows outside any
// pack are not checked.
func CheckInstancePool(instances []Instance, workflow, pool string) error {
	var own, other *Instance
	for i := range instances {
		in := &instances[i]
		hasPool := slices.Contains(in.Pools, pool)
		if slices.Contains(in.Workflows, workflow) {
			if hasPool {
				return nil
			}
			own = in
		} else if hasPool && other == nil {
			other = in
		}
	}
	if own == nil || other == nil {
		return nil
	}
	return fmt.Errorf("pool %q belongs to pack instance %s, not %s's %s", pool, instanceName(*other), workflow, instanceName(*own))
}

// instanceName names a packs entry in errors: its path, with the prefix.
func instanceName(in Instance) string {
	if in.Prefix == "" {
		return in.Path
	}
	return fmt.Sprintf("%s (prefix %s)", in.Path, in.Prefix)
}
