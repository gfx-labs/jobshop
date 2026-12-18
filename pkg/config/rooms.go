package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// RoomConfig declares a persistent chat room in jobshop.yaml. On controller
// startup and config reload, declared rooms and their source=config gateway
// bindings are reconciled into the database (Postgres or SQLite) while
// preserving dynamically added rooms and bindings.
type RoomConfig struct {
	Pool      string              `yaml:"pool" json:"pool"`
	Name      string              `yaml:"name,omitempty" json:"name,omitempty"`
	Key       string              `yaml:"key,omitempty" json:"key,omitempty"`
	ReplyMode string              `yaml:"reply_mode,omitempty" json:"reply_mode,omitempty"`
	Prompt    string              `yaml:"prompt,omitempty" json:"prompt,omitempty"`
	Bindings  []RoomBindingConfig `yaml:"bindings,omitempty" json:"bindings,omitempty"`
}

// RoomBindingConfig declares one gateway channel binding on a RoomConfig.
type RoomBindingConfig struct {
	Gateway     string            `yaml:"gateway" json:"gateway"`
	Channel     string            `yaml:"channel" json:"channel"`
	Label       string            `yaml:"label,omitempty" json:"label,omitempty"`
	Direction   string            `yaml:"direction,omitempty" json:"direction,omitempty"`
	RelayHumans *bool             `yaml:"relay_humans,omitempty" json:"relay_humans,omitempty"`
	Meta        map[string]string `yaml:"meta,omitempty" json:"meta,omitempty"`
}

// EffectiveName returns the room's display name, falling back to its config ID.
func (r RoomConfig) EffectiveName(id string) string {
	if s := strings.TrimSpace(r.Name); s != "" {
		return s
	}
	return id
}

// EffectiveKey returns the room's stable routing key, falling back to "room:<id>".
func (r RoomConfig) EffectiveKey(id string) string {
	if s := strings.TrimSpace(r.Key); s != "" {
		return s
	}
	return "room:" + id
}

func (c *Config) checkRooms() error {
	if len(c.Rooms) == 0 {
		return nil
	}
	seenKeys := map[string]string{}
	seenNames := map[string]string{}
	seenBindings := map[string]string{}
	for _, id := range slices.Sorted(maps.Keys(c.Rooms)) {
		if id == "" || strings.ContainsAny(id, " \t\r\n") {
			return fmt.Errorf("%s: rooms: invalid room id %q", FileName, id)
		}
		r := c.Rooms[id]
		pl, ok := c.Pools[r.Pool]
		if !ok || !pl.Chat() {
			return fmt.Errorf("%s: rooms.%s: pool %q must be a configured chat pool (type: chat)", FileName, id, r.Pool)
		}
		if r.ReplyMode != "" && r.ReplyMode != "always" && r.ReplyMode != "mention" {
			return fmt.Errorf("%s: rooms.%s: reply_mode %q must be \"always\" or \"mention\"", FileName, id, r.ReplyMode)
		}
		key := r.EffectiveKey(id)
		if strings.ContainsAny(key, " \t\r\n") {
			return fmt.Errorf("%s: rooms.%s: key %q must not contain whitespace", FileName, id, key)
		}
		if prev, dup := seenKeys[key]; dup {
			return fmt.Errorf("%s: rooms.%s: key %q is already used by rooms.%s", FileName, id, key, prev)
		}
		seenKeys[key] = id
		nameKey := strings.ToLower(strings.Join(strings.Fields(r.EffectiveName(id)), " "))
		if prev, dup := seenNames[nameKey]; dup {
			return fmt.Errorf("%s: rooms.%s: name %q conflicts with rooms.%s", FileName, id, r.EffectiveName(id), prev)
		}
		seenNames[nameKey] = id
		for i, b := range r.Bindings {
			rb := domain.RoomBinding{
				Gateway:     b.Gateway,
				Channel:     b.Channel,
				Session:     id,
				Label:       b.Label,
				Direction:   b.Direction,
				RelayHumans: b.RelayHumans,
				Source:      domain.BindingSourceConfig,
				Meta:        b.Meta,
			}
			if err := rb.Validate(); err != nil {
				return fmt.Errorf("%s: rooms.%s.bindings[%d]: %w", FileName, id, i, err)
			}
			bk := rb.Key()
			if prev, dup := seenBindings[bk]; dup {
				return fmt.Errorf("%s: rooms.%s.bindings[%d]: %q is already bound to rooms.%s", FileName, id, i, bk, prev)
			}
			seenBindings[bk] = id
		}
	}
	return nil
}
