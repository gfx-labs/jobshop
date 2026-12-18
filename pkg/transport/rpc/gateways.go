package rpc

import (
	"encoding/json"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Room binding, gateway registry, and gateway state RPC methods backed by
// store collections (Postgres/SQLite).
var (
	MethodRoomBindingList    = register("room.binding.list", RoomBindingListParams{}, []domain.RoomBinding{})
	MethodRoomBindingPut     = register("room.binding.put", RoomBindingPutParams{}, domain.RoomBinding{})
	MethodRoomBindingDelete  = register("room.binding.delete", RoomBindingDeleteParams{}, DeleteResult{})
	MethodGatewayList        = register("gateway.list", GatewayListParams{}, []domain.GatewayRecord{})
	MethodGatewayPut         = register("gateway.put", GatewayPutParams{}, domain.GatewayRecord{})
	MethodGatewayDelete      = register("gateway.delete", GatewayDeleteParams{}, DeleteResult{})
	MethodGatewayStateGet    = register("gateway.state.get", GatewayStateGetParams{}, domain.GatewayState{})
	MethodGatewayStateSet    = register("gateway.state.set", GatewayStateSetParams{}, domain.GatewayState{})
	MethodGatewayStateList   = register("gateway.state.list", GatewayStateListParams{}, []domain.GatewayState{})
	MethodGatewayStateDelete = register("gateway.state.delete", GatewayStateGetParams{}, DeleteResult{})
)

// RoomBindingListParams filters room-to-gateway bindings.
type RoomBindingListParams struct {
	Session string `json:"session,omitempty"`
	Gateway string `json:"gateway,omitempty"`
	Channel string `json:"channel,omitempty"`
}

// RoomBindingPutParams creates or updates a gateway channel binding on a room
// or thread session.
type RoomBindingPutParams struct {
	Session     string            `json:"session"`
	Gateway     string            `json:"gateway"`
	Channel     string            `json:"channel"`
	Label       string            `json:"label,omitempty"`
	Direction   string            `json:"direction,omitempty"`
	RelayHumans *bool             `json:"relay_humans,omitempty"`
	Meta        map[string]string `json:"meta,omitempty"`
}

// RoomBindingDeleteParams removes a binding by (gateway, channel). If Session
// is set, it also verifies the binding belongs to that session.
type RoomBindingDeleteParams struct {
	Gateway string `json:"gateway"`
	Channel string `json:"channel"`
	Session string `json:"session,omitempty"`
}

// DeleteResult reports whether a record was removed.
type DeleteResult struct {
	Removed bool `json:"removed"`
}

// GatewayListParams filters registered gateways.
type GatewayListParams struct {
	Kind string `json:"kind,omitempty"`
}

// GatewayPutParams registers or updates an external gateway's config or status
// in the database.
type GatewayPutParams struct {
	Name    string          `json:"name"`
	Kind    string          `json:"kind"`
	Label   string          `json:"label,omitempty"`
	Enabled *bool           `json:"enabled,omitempty"`
	Config  json.RawMessage `json:"config,omitempty"`
	Status  string          `json:"status,omitempty"`
	Error   string          `json:"error,omitempty"`
	Seen    bool            `json:"seen,omitempty"`
}

// GatewayDeleteParams deletes a registered gateway by name.
type GatewayDeleteParams struct {
	Name string `json:"name"`
}

// GatewayStateGetParams addresses one gateway state entry by (gateway, scope).
type GatewayStateGetParams struct {
	Gateway string `json:"gateway"`
	Scope   string `json:"scope"`
}

// GatewayStateSetParams writes durable runtime state for a gateway scope.
// IfRevision > 0 enforces optimistic concurrency against the stored revision.
type GatewayStateSetParams struct {
	Gateway    string          `json:"gateway"`
	Scope      string          `json:"scope"`
	Session    string          `json:"session,omitempty"`
	Channel    string          `json:"channel,omitempty"`
	LastSeq    int64           `json:"last_seq,omitempty"`
	Cursor     string          `json:"cursor,omitempty"`
	Data       json.RawMessage `json:"data,omitempty"`
	IfRevision int64           `json:"if_revision,omitempty"`
}

// GatewayStateListParams lists stored gateway state entries.
type GatewayStateListParams struct {
	Gateway string `json:"gateway,omitempty"`
	Session string `json:"session,omitempty"`
	Channel string `json:"channel,omitempty"`
}
