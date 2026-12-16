package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/goccy/go-yaml"
	"github.com/goccy/go-yaml/ast"

	"github.com/gfx-labs/jobshop/pkg/pack"
)

// Last good config (#227). After each successful load the controller
// saves the merged config, packs already applied, so a later start whose
// live packs need a newer binary can keep serving with it.

// LastGoodName is the saved merged config in the root.
const LastGoodName = "config.last-good.yaml"

// LastGood returns the saved last good config path.
func (r Root) LastGood() string { return filepath.Join(r.Dir, LastGoodName) }

type lastGoodSnapshot struct {
	Config   any               `yaml:"config"`
	Metadata *lastGoodMetadata `yaml:"metadata"`
}

type lastGoodMetadata struct {
	Version     int               `yaml:"version"`
	Instances   []pack.Instance   `yaml:"instances"`
	HookDigests map[string]string `yaml:"hook_digests"`
}

// SaveLastGood writes c (merged, with no pack selector) to path atomically.
func SaveLastGood(path string, c *Config) error {
	metadata := &lastGoodMetadata{Version: 1, Instances: append([]pack.Instance{}, c.Instances...), HookDigests: c.HookDigests}
	if err := validateLastGoodMetadata(c, metadata); err != nil {
		return fmt.Errorf("%s: %w", LastGoodName, err)
	}
	cc := *c
	cc.Pack = ""
	b, err := yaml.Marshal(lastGoodSnapshot{Config: &cc, Metadata: metadata})
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// LoadLastGood restores merged definitions and their accepted hook authority.
func LoadLastGood(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := parseLastGood(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", LastGoodName, err)
	}
	return c, nil
}

func parseLastGood(b []byte) (*Config, error) {
	docNode, err := parseYAMLNode(b)
	if err != nil {
		return nil, err
	}
	var metadata *lastGoodMetadata
	if mapping, ok := astUnwrap(docNode).(*ast.MappingNode); ok {
		configNode := astField(mapping, "config")
		metaNode := astField(mapping, "metadata")
		if configNode != nil || metaNode != nil {
			for _, kv := range mapping.Values {
				if k := astKeyName(kv.Key); k != "config" && k != "metadata" {
					return nil, fmt.Errorf("unknown field %q", k)
				}
			}
			cm, ok := astUnwrap(configNode).(*ast.MappingNode)
			if !ok || len(cm.Values) == 0 || metaNode == nil || astUnwrap(metaNode).Type() == ast.NullType {
				return nil, errors.New("last-good snapshot requires config and metadata")
			}
			metadata = &lastGoodMetadata{}
			if err := yaml.NodeToValue(metaNode, metadata, yaml.Strict()); err != nil {
				return nil, err
			}
			docNode = cm
		}
	}
	// Prior binaries saved an empty packs selector even after merging it.
	if m, ok := astUnwrap(docNode).(*ast.MappingNode); ok {
		m.Values = slices.DeleteFunc(m.Values, func(kv *ast.MappingValueNode) bool {
			if astKeyName(kv.Key) != "packs" {
				return false
			}
			seq, ok := astUnwrap(kv.Value).(*ast.SequenceNode)
			return ok && len(seq.Values) == 0
		})
	}
	c, err := parseNode(docNode, nil)
	if err != nil {
		return nil, err
	}
	if err := c.checkSandboxes(); err != nil {
		return nil, err
	}
	if err := validateLastGoodMetadata(c, metadata); err != nil {
		return nil, err
	}
	if metadata != nil {
		c.Instances, c.HookDigests = metadata.Instances, metadata.HookDigests
	}
	return c, nil
}

func validateLastGoodMetadata(c *Config, metadata *lastGoodMetadata) error {
	if metadata != nil {
		if metadata.Version != 1 {
			return fmt.Errorf("unsupported last-good metadata version %d", metadata.Version)
		}
		if metadata.Instances == nil {
			return errors.New("last-good metadata requires authoritative instances")
		}
		for _, instance := range metadata.Instances {
			if strings.TrimSpace(instance.Path) == "" || instance.Prefix != "" && !pack.ValidPrefix(instance.Prefix) {
				return errors.New("last-good metadata contains an invalid pack instance")
			}
		}
	}
	for _, e := range c.ScriptEntries() {
		if e.Entry == "" {
			continue
		}
		if metadata == nil || strings.TrimSpace(metadata.HookDigests[e.Entry]) == "" {
			return fmt.Errorf("hook %q requires accepted last-good metadata and digest", e.Entry)
		}
	}
	return nil
}

// LoadOrLastGood loads the root's config. If only a pack fails and a
// last good config exists, it returns that config and the pack error;
// any other failure returns a nil config.
func LoadOrLastGood(r Root) (*Config, error) {
	c, err := Load(r)
	if err == nil {
		return c, nil
	}
	if !errors.Is(err, pack.ErrPack) {
		return nil, err
	}
	lg, lerr := LoadLastGood(r.LastGood())
	if lerr != nil {
		return nil, err
	}
	return lg, err
}
