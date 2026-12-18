package domain

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// RoomBinding direction values control message flow between a Jobshop room
// and an external gateway channel.
const (
	BindingBidirectional = "bidirectional"
	BindingInbound       = "inbound"
	BindingOutbound      = "outbound"
)

// BindingSource values distinguish dynamic API/UI bindings from declarative
// jobshop.yaml room bindings.
const (
	BindingSourceDynamic = "dynamic"
	BindingSourceConfig  = "config"
)

// MessageOrigin identifies the external gateway and channel that produced a
// message. It is preserved on message tickets, session events, and journal
// presentation frames for cross-gateway loop prevention, UI badges, and
// agent context.
type MessageOrigin struct {
	Gateway   string `json:"gateway"`
	Channel   string `json:"channel"`
	MessageID string `json:"message_id,omitempty"`
	Author    string `json:"author,omitempty"`
	AuthorID  string `json:"author_id,omitempty"`
}

// Validate checks that non-nil origin fields are well-formed.
func (o *MessageOrigin) Validate() error {
	if o == nil {
		return nil
	}
	if err := validateGatewayToken("origin.gateway", o.Gateway); err != nil {
		return err
	}
	if err := validateChannelToken("origin.channel", o.Channel); err != nil {
		return err
	}
	return nil
}

// RoomBinding connects one Jobshop room (or thread session) to one external
// gateway channel. One room may hold many bindings across multiple gateways;
// each (gateway, channel) pair binds at most one session at a time.
type RoomBinding struct {
	Gateway     string            `json:"gateway"`
	Channel     string            `json:"channel"`
	Session     string            `json:"session"`
	Label       string            `json:"label,omitempty"`
	Direction   string            `json:"direction,omitempty"`
	RelayHumans *bool             `json:"relay_humans,omitempty"`
	Source      string            `json:"source,omitempty"`
	Meta        map[string]string `json:"meta,omitempty"`
	CreatedBy   string            `json:"created_by,omitempty"`
	CreatedAt   time.Time         `json:"created_at,omitzero"`
	UpdatedAt   time.Time         `json:"updated_at,omitzero"`
}

// BindingKey returns the canonical unique key "<gateway>:<channel>".
func BindingKey(gateway, channel string) string {
	return strings.TrimSpace(gateway) + ":" + strings.TrimSpace(channel)
}

// Key returns the binding's canonical "<gateway>:<channel>" key.
func (b RoomBinding) Key() string {
	return BindingKey(b.Gateway, b.Channel)
}

// EffectiveDirection normalizes an empty direction to BindingBidirectional.
func (b RoomBinding) EffectiveDirection() string {
	if b.Direction == "" {
		return BindingBidirectional
	}
	return b.Direction
}

// AllowsInbound reports whether messages from this gateway channel may enter the room.
func (b RoomBinding) AllowsInbound() bool {
	d := b.EffectiveDirection()
	return d == BindingBidirectional || d == BindingInbound
}

// AllowsOutbound reports whether room replies and notes should stream to this channel.
func (b RoomBinding) AllowsOutbound() bool {
	d := b.EffectiveDirection()
	return d == BindingBidirectional || d == BindingOutbound
}

// RelaysHumans reports whether human messages from other gateways or Desk
// should be forwarded to this channel. Defaults to true when nil.
func (b RoomBinding) RelaysHumans() bool {
	return b.RelayHumans == nil || *b.RelayHumans
}

// Validate checks binding identifiers, direction, and source.
func (b RoomBinding) Validate() error {
	if err := validateGatewayToken("gateway", b.Gateway); err != nil {
		return err
	}
	if err := validateChannelToken("channel", b.Channel); err != nil {
		return err
	}
	if strings.TrimSpace(b.Session) == "" {
		return fmt.Errorf("%w: binding session is required", ErrInvalid)
	}
	if err := CheckBindingDirection(b.Direction); err != nil {
		return err
	}
	if b.Source != "" && b.Source != BindingSourceDynamic && b.Source != BindingSourceConfig {
		return fmt.Errorf("%w: binding source must be %q or %q", ErrInvalid, BindingSourceDynamic, BindingSourceConfig)
	}
	return nil
}

// CheckBindingDirection validates a RoomBinding.Direction value.
func CheckBindingDirection(dir string) error {
	switch dir {
	case "", BindingBidirectional, BindingInbound, BindingOutbound:
		return nil
	default:
		return fmt.Errorf("%w: binding direction must be %q, %q, or %q", ErrInvalid, BindingBidirectional, BindingInbound, BindingOutbound)
	}
}

// GatewayRecord persists an external gateway's configuration and status in the
// database (Postgres or SQLite).
type GatewayRecord struct {
	Name       string          `json:"name"`
	Kind       string          `json:"kind"`
	Label      string          `json:"label,omitempty"`
	Enabled    bool            `json:"enabled"`
	Config     json.RawMessage `json:"config,omitempty"`
	Status     string          `json:"status,omitempty"`
	Error      string          `json:"error,omitempty"`
	Source     string          `json:"source,omitempty"`
	LastSeenAt time.Time       `json:"last_seen_at,omitzero"`
	UpdatedBy  string          `json:"updated_by,omitempty"`
	UpdatedAt  time.Time       `json:"updated_at,omitzero"`
}

// Validate checks a GatewayRecord before storing it.
func (g GatewayRecord) Validate() error {
	if err := validateGatewayToken("gateway name", g.Name); err != nil {
		return err
	}
	if err := validateGatewayToken("gateway kind", g.Kind); err != nil {
		return err
	}
	if len(g.Config) > 0 && !json.Valid(g.Config) {
		return fmt.Errorf("%w: gateway config must be valid JSON", ErrInvalid)
	}
	if g.Source != "" && g.Source != BindingSourceDynamic && g.Source != BindingSourceConfig {
		return fmt.Errorf("%w: gateway source must be %q or %q", ErrInvalid, BindingSourceDynamic, BindingSourceConfig)
	}
	return nil
}

// GatewayState stores durable per-gateway or per-scope runtime state (such as
// stream sequence cursors and external message/thread mappings) in Postgres/SQLite
// so external gateway adapters remain stateless.
type GatewayState struct {
	Gateway   string          `json:"gateway"`
	Scope     string          `json:"scope"`
	Session   string          `json:"session,omitempty"`
	Channel   string          `json:"channel,omitempty"`
	LastSeq   int64           `json:"last_seq,omitempty"`
	Cursor    string          `json:"cursor,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	Revision  int64           `json:"revision,omitempty"`
	UpdatedAt time.Time       `json:"updated_at,omitzero"`
}

// GatewayStateKey returns the canonical collection key "<gateway>/<scope>".
func GatewayStateKey(gateway, scope string) string {
	return strings.TrimSpace(gateway) + "/" + strings.TrimSpace(scope)
}

// Validate checks a GatewayState before storing it.
func (s GatewayState) Validate() error {
	if err := validateGatewayToken("gateway", s.Gateway); err != nil {
		return err
	}
	if err := validateChannelToken("scope", s.Scope); err != nil {
		return err
	}
	if s.LastSeq < 0 {
		return fmt.Errorf("%w: last_seq must not be negative", ErrInvalid)
	}
	if len(s.Data) > 0 && !json.Valid(s.Data) {
		return fmt.Errorf("%w: gateway state data must be valid JSON", ErrInvalid)
	}
	return nil
}

func validateGatewayToken(field, val string) error {
	if val == "" || strings.TrimSpace(val) != val || strings.ContainsAny(val, " \t\r\n:/") {
		return fmt.Errorf("%w: invalid %s %q", ErrInvalid, field, val)
	}
	if len(val) > 64 {
		return fmt.Errorf("%w: %s %q is too long", ErrInvalid, field, val)
	}
	return nil
}

func validateChannelToken(field, val string) error {
	if val == "" || strings.TrimSpace(val) != val || strings.ContainsAny(val, " \t\r\n") {
		return fmt.Errorf("%w: invalid %s %q", ErrInvalid, field, val)
	}
	if len(val) > 256 {
		return fmt.Errorf("%w: %s %q is too long", ErrInvalid, field, val)
	}
	return nil
}
