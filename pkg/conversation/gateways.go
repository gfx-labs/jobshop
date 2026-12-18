package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// CollectionStore is the slice of store.Store needed for DB-backed room
// bindings, gateway registry records, and gateway runtime state.
type CollectionStore interface {
	Collection(ctx context.Context, spec store.CollectionSpec) (store.Collection, error)
}

// RoomBindingsSpec stores room-to-gateway channel bindings in Postgres/SQLite.
// Natural key is "<gateway>:<channel>", guaranteeing one active room per
// external channel while allowing many bindings per room across gateways.
var RoomBindingsSpec = store.CollectionSpec{
	Name: "room_bindings",
	Index: []store.Field{
		{Name: "session", Path: "session"},
		{Name: "gateway", Path: "gateway"},
		{Name: "channel", Path: "channel"},
		{Name: "source", Path: "source"},
	},
}

// GatewaysSpec stores registered external gateway configurations and health in
// Postgres/SQLite. Natural key is the gateway's unique name.
var GatewaysSpec = store.CollectionSpec{
	Name: "gateways",
	Index: []store.Field{
		{Name: "kind", Path: "kind"},
		{Name: "source", Path: "source"},
	},
}

// GatewayStateSpec stores durable per-gateway / per-scope runtime state (seq
// cursors, external message/thread mappings, arbitrary JSON state) in
// Postgres/SQLite so gateway adapters stay stateless.
var GatewayStateSpec = store.CollectionSpec{
	Name: "gateway_state",
	Index: []store.Field{
		{Name: "gateway", Path: "gateway"},
		{Name: "session", Path: "session"},
		{Name: "channel", Path: "channel"},
	},
}

func decodeJSON[T any](raw json.RawMessage) (T, error) {
	var v T
	if len(raw) == 0 {
		return v, nil
	}
	err := json.Unmarshal(raw, &v)
	return v, err
}

// UpsertBinding inserts or updates a RoomBinding. Binding an already-bound
// (gateway, channel) to a different session returns ErrConflict unless
// allowRebind is true.
func UpsertBinding(ctx context.Context, st CollectionStore, b domain.RoomBinding, now time.Time, allowRebind bool) (domain.RoomBinding, error) {
	if b.Direction == "" {
		b.Direction = domain.BindingBidirectional
	}
	if b.Source == "" {
		b.Source = domain.BindingSourceDynamic
	}
	if err := b.Validate(); err != nil {
		return domain.RoomBinding{}, err
	}
	col, err := st.Collection(ctx, RoomBindingsSpec)
	if err != nil {
		return domain.RoomBinding{}, err
	}
	key := b.Key()
	for range 4 {
		if b.CreatedAt.IsZero() {
			b.CreatedAt = now
		}
		b.UpdatedAt = now
		raw, err := json.Marshal(b)
		if err != nil {
			return domain.RoomBinding{}, err
		}
		rec, created, err := col.Put(ctx, store.Record{Key: key, State: b.Source, Value: raw})
		if err != nil {
			return domain.RoomBinding{}, err
		}
		if created {
			return b, nil
		}
		prev, err := decodeJSON[domain.RoomBinding](rec.Value)
		if err != nil {
			return domain.RoomBinding{}, err
		}
		if !allowRebind && prev.Session != "" && prev.Session != b.Session {
			return domain.RoomBinding{}, fmt.Errorf("%w: %s is already bound to session %s", domain.ErrConflict, key, prev.Session)
		}
		if !prev.CreatedAt.IsZero() {
			b.CreatedAt = prev.CreatedAt
		}
		if b.CreatedBy == "" {
			b.CreatedBy = prev.CreatedBy
		}
		raw, err = json.Marshal(b)
		if err != nil {
			return domain.RoomBinding{}, err
		}
		rec.State = b.Source
		rec.Value = raw
		if _, err := col.Update(ctx, rec); err != nil {
			if errors.Is(err, domain.ErrConflict) {
				continue
			}
			return domain.RoomBinding{}, err
		}
		return b, nil
	}
	return domain.RoomBinding{}, fmt.Errorf("%w: concurrent update to room binding %s", domain.ErrConflict, key)
}

// GetBinding fetches one binding by (gateway, channel).
func GetBinding(ctx context.Context, st CollectionStore, gateway, channel string) (domain.RoomBinding, error) {
	col, err := st.Collection(ctx, RoomBindingsSpec)
	if err != nil {
		return domain.RoomBinding{}, err
	}
	rec, err := col.Get(ctx, domain.BindingKey(gateway, channel))
	if err != nil {
		return domain.RoomBinding{}, err
	}
	return decodeJSON[domain.RoomBinding](rec.Value)
}

// GetBindingByKey fetches one binding by its canonical "<gateway>:<channel>" key.
func GetBindingByKey(ctx context.Context, st CollectionStore, key string) (domain.RoomBinding, bool, error) {
	gw, ch, ok := strings.Cut(key, ":")
	if !ok || gw == "" || ch == "" {
		return domain.RoomBinding{}, false, nil
	}
	b, err := GetBinding(ctx, st, gw, ch)
	if errors.Is(err, domain.ErrNotFound) {
		return domain.RoomBinding{}, false, nil
	}
	if err != nil {
		return domain.RoomBinding{}, false, err
	}
	return b, true, nil
}

// ListBindings returns bindings filtered by optional session, gateway, channel, and source.
func ListBindings(ctx context.Context, st CollectionStore, session, gateway, channel, source string) ([]domain.RoomBinding, error) {
	col, err := st.Collection(ctx, RoomBindingsSpec)
	if err != nil {
		return nil, err
	}
	where := map[string]string{}
	if session != "" {
		where["session"] = session
	}
	if gateway != "" {
		where["gateway"] = gateway
	}
	if channel != "" {
		where["channel"] = channel
	}
	if source != "" {
		where["source"] = source
	}
	recs, err := col.List(ctx, store.RecordFilter{Where: where, Limit: store.NoLimit})
	if err != nil {
		return nil, err
	}
	out := make([]domain.RoomBinding, 0, len(recs))
	for _, r := range recs {
		b, err := decodeJSON[domain.RoomBinding](r.Value)
		if err != nil {
			continue
		}
		out = append(out, b)
	}
	return out, nil
}

// DeleteBinding removes one binding by (gateway, channel). If session is
// non-empty, it refuses to delete a binding owned by another session.
func DeleteBinding(ctx context.Context, st CollectionStore, gateway, channel, session string) (bool, error) {
	col, err := st.Collection(ctx, RoomBindingsSpec)
	if err != nil {
		return false, err
	}
	key := domain.BindingKey(gateway, channel)
	if session != "" {
		rec, err := col.Get(ctx, key)
		if errors.Is(err, domain.ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		b, err := decodeJSON[domain.RoomBinding](rec.Value)
		if err != nil {
			return false, err
		}
		if b.Session != session {
			return false, fmt.Errorf("%w: binding %s belongs to session %s, not %s", domain.ErrConflict, key, b.Session, session)
		}
	}
	n, err := col.Delete(ctx, store.RecordFilter{Keys: []string{key}})
	return n > 0, err
}

// DeleteSessionBindings removes all bindings for a session (for example when
// archiving a room).
func DeleteSessionBindings(ctx context.Context, st CollectionStore, session string) (int, error) {
	if session == "" {
		return 0, nil
	}
	col, err := st.Collection(ctx, RoomBindingsSpec)
	if err != nil {
		return 0, err
	}
	return col.Delete(ctx, store.RecordFilter{Where: map[string]string{"session": session}})
}

// UpsertGateway inserts or updates a GatewayRecord in the database.
func UpsertGateway(ctx context.Context, st CollectionStore, p rpc.GatewayPutParams, actor string, now time.Time) (domain.GatewayRecord, error) {
	col, err := st.Collection(ctx, GatewaysSpec)
	if err != nil {
		return domain.GatewayRecord{}, err
	}
	enabled := true
	if p.Enabled != nil {
		enabled = *p.Enabled
	}
	recVal := domain.GatewayRecord{
		Name:      p.Name,
		Kind:      p.Kind,
		Label:     p.Label,
		Enabled:   enabled,
		Config:    p.Config,
		Status:    p.Status,
		Error:     p.Error,
		Source:    domain.BindingSourceDynamic,
		UpdatedBy: actor,
		UpdatedAt: now,
	}
	if p.Seen {
		recVal.LastSeenAt = now
	}
	if err := recVal.Validate(); err != nil {
		return domain.GatewayRecord{}, err
	}
	for range 4 {
		raw, err := json.Marshal(recVal)
		if err != nil {
			return domain.GatewayRecord{}, err
		}
		rec, created, err := col.Put(ctx, store.Record{Key: recVal.Name, State: recVal.Status, Value: raw})
		if err != nil {
			return domain.GatewayRecord{}, err
		}
		if created {
			return recVal, nil
		}
		prev, err := decodeJSON[domain.GatewayRecord](rec.Value)
		if err != nil {
			return domain.GatewayRecord{}, err
		}
		next := recVal
		if p.Enabled == nil {
			next.Enabled = prev.Enabled
		}
		if p.Label == "" {
			next.Label = prev.Label
		}
		if len(p.Config) == 0 {
			next.Config = prev.Config
		}
		if p.Status == "" {
			next.Status = prev.Status
		}
		if !p.Seen {
			next.LastSeenAt = prev.LastSeenAt
		}
		if prev.Source != "" {
			next.Source = prev.Source
		}
		raw, err = json.Marshal(next)
		if err != nil {
			return domain.GatewayRecord{}, err
		}
		rec.State = next.Status
		rec.Value = raw
		if _, err := col.Update(ctx, rec); err != nil {
			if errors.Is(err, domain.ErrConflict) {
				continue
			}
			return domain.GatewayRecord{}, err
		}
		return next, nil
	}
	return domain.GatewayRecord{}, fmt.Errorf("%w: concurrent update to gateway %s", domain.ErrConflict, p.Name)
}

// ListGateways returns registered gateways, optionally filtered by kind.
func ListGateways(ctx context.Context, st CollectionStore, kind string) ([]domain.GatewayRecord, error) {
	col, err := st.Collection(ctx, GatewaysSpec)
	if err != nil {
		return nil, err
	}
	where := map[string]string{}
	if kind != "" {
		where["kind"] = kind
	}
	recs, err := col.List(ctx, store.RecordFilter{Where: where, Limit: store.NoLimit})
	if err != nil {
		return nil, err
	}
	out := make([]domain.GatewayRecord, 0, len(recs))
	for _, r := range recs {
		g, err := decodeJSON[domain.GatewayRecord](r.Value)
		if err != nil {
			continue
		}
		out = append(out, g)
	}
	return out, nil
}

// DeleteGateway removes a registered gateway record by name.
func DeleteGateway(ctx context.Context, st CollectionStore, name string) (bool, error) {
	if strings.TrimSpace(name) == "" {
		return false, fmt.Errorf("%w: gateway name is required", domain.ErrInvalid)
	}
	col, err := st.Collection(ctx, GatewaysSpec)
	if err != nil {
		return false, err
	}
	n, err := col.Delete(ctx, store.RecordFilter{Keys: []string{name}})
	return n > 0, err
}

// GetGatewayState fetches one durable gateway state entry by (gateway, scope).
func GetGatewayState(ctx context.Context, st CollectionStore, gateway, scope string) (domain.GatewayState, error) {
	if err := (domain.GatewayState{Gateway: gateway, Scope: scope}).Validate(); err != nil {
		return domain.GatewayState{}, err
	}
	col, err := st.Collection(ctx, GatewayStateSpec)
	if err != nil {
		return domain.GatewayState{}, err
	}
	rec, err := col.Get(ctx, domain.GatewayStateKey(gateway, scope))
	if err != nil {
		return domain.GatewayState{}, err
	}
	stVal, err := decodeJSON[domain.GatewayState](rec.Value)
	if err != nil {
		return domain.GatewayState{}, err
	}
	stVal.Revision = rec.Revision
	return stVal, nil
}

// SetGatewayState writes durable gateway state. When IfRevision > 0, updates
// fail with ErrConflict unless the stored revision matches.
func SetGatewayState(ctx context.Context, st CollectionStore, p rpc.GatewayStateSetParams, now time.Time) (domain.GatewayState, error) {
	val := domain.GatewayState{
		Gateway:   p.Gateway,
		Scope:     p.Scope,
		Session:   p.Session,
		Channel:   p.Channel,
		LastSeq:   p.LastSeq,
		Cursor:    p.Cursor,
		Data:      p.Data,
		UpdatedAt: now,
	}
	if err := val.Validate(); err != nil {
		return domain.GatewayState{}, err
	}
	col, err := st.Collection(ctx, GatewayStateSpec)
	if err != nil {
		return domain.GatewayState{}, err
	}
	key := domain.GatewayStateKey(p.Gateway, p.Scope)
	for range 4 {
		raw, err := json.Marshal(val)
		if err != nil {
			return domain.GatewayState{}, err
		}
		rec, created, err := col.Put(ctx, store.Record{Key: key, Value: raw})
		if err != nil {
			return domain.GatewayState{}, err
		}
		if created {
			if p.IfRevision > 0 {
				// Record did not exist yet; optimistic revision check fails.
				_, _ = col.Delete(ctx, store.RecordFilter{Keys: []string{key}})
				return domain.GatewayState{}, fmt.Errorf("%w: gateway state %s does not exist at revision %d", domain.ErrConflict, key, p.IfRevision)
			}
			val.Revision = rec.Revision
			return val, nil
		}
		if p.IfRevision > 0 && rec.Revision != p.IfRevision {
			return domain.GatewayState{}, fmt.Errorf("%w: gateway state %s revision %d != expected %d", domain.ErrConflict, key, rec.Revision, p.IfRevision)
		}
		rec.Value = raw
		updated, err := col.Update(ctx, rec)
		if err != nil {
			if errors.Is(err, domain.ErrConflict) && p.IfRevision == 0 {
				continue
			}
			return domain.GatewayState{}, err
		}
		val.Revision = updated.Revision
		return val, nil
	}
	return domain.GatewayState{}, fmt.Errorf("%w: concurrent update to gateway state %s", domain.ErrConflict, key)
}

// ListGatewayStates returns durable gateway state entries matching optional filters.
func ListGatewayStates(ctx context.Context, st CollectionStore, gateway, session, channel string) ([]domain.GatewayState, error) {
	col, err := st.Collection(ctx, GatewayStateSpec)
	if err != nil {
		return nil, err
	}
	where := map[string]string{}
	if gateway != "" {
		where["gateway"] = gateway
	}
	if session != "" {
		where["session"] = session
	}
	if channel != "" {
		where["channel"] = channel
	}
	recs, err := col.List(ctx, store.RecordFilter{Where: where, Limit: store.NoLimit})
	if err != nil {
		return nil, err
	}
	out := make([]domain.GatewayState, 0, len(recs))
	for _, r := range recs {
		s, err := decodeJSON[domain.GatewayState](r.Value)
		if err != nil {
			continue
		}
		s.Revision = r.Revision
		out = append(out, s)
	}
	return out, nil
}

// DeleteGatewayState deletes one gateway state entry.
func DeleteGatewayState(ctx context.Context, st CollectionStore, gateway, scope string) (bool, error) {
	if err := (domain.GatewayState{Gateway: gateway, Scope: scope}).Validate(); err != nil {
		return false, err
	}
	col, err := st.Collection(ctx, GatewayStateSpec)
	if err != nil {
		return false, err
	}
	n, err := col.Delete(ctx, store.RecordFilter{Keys: []string{domain.GatewayStateKey(gateway, scope)}})
	return n > 0, err
}

// FilterGatewayEvent applies a RoomBinding's direction, relay_humans, and
// origin loop-prevention rules to a SessionEvent before streaming it to a
// subscribed gateway. Returns (filteredEvent, true) if the event should be
// emitted, or (_, false) if it should be suppressed.
func FilterGatewayEvent(b domain.RoomBinding, ev rpc.SessionEvent) (rpc.SessionEvent, bool) {
	if ev.Type == rpc.EventState {
		return ev, true
	}
	if !b.AllowsOutbound() {
		return ev, false
	}
	switch ev.Type {
	case rpc.EventNote:
		kept := filterPromptMessages(b, ev.Messages, false)
		if len(kept) == 0 {
			return ev, false
		}
		ev.Messages = kept
		if len(kept) == 1 {
			ev.Text = kept[0].Text
		}
		return ev, true
	case rpc.EventTurnStart:
		// Skip passive messages already emitted as EventNote, self-originated
		// echoes, and (when relay_humans is false) human messages from other
		// gateways or Desk.
		kept := filterPromptMessages(b, ev.Messages, true)
		if len(kept) == 0 {
			return ev, false
		}
		ev.Messages = kept
		return ev, true
	default:
		// Agent replies (text, image, tool, reasoning, usage, turn_end) always
		// fan out to outbound/bidirectional bindings.
		return ev, true
	}
}

func filterPromptMessages(b domain.RoomBinding, msgs []rpc.PromptMessage, skipPassive bool) []rpc.PromptMessage {
	var out []rpc.PromptMessage
	for _, m := range msgs {
		if skipPassive && m.Passive {
			continue
		}
		if m.Origin != nil && m.Origin.Gateway == b.Gateway && (b.Channel == "" || m.Origin.Channel == b.Channel) {
			continue
		}
		isHuman := m.Origin != nil || strings.HasPrefix(m.From, rpc.DeskActorPrefix)
		if isHuman && !b.RelaysHumans() {
			continue
		}
		out = append(out, m)
	}
	return out
}
