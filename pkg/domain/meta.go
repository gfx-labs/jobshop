package domain

import (
	"bytes"
	"encoding/json"
)

// Readers for the meta packs on a ticket (see NormalizeMeta). They never
// fail: a ticket with no or malformed meta has no packs.

// DecodeMeta decodes meta[pack] into T. ok is false when raw is empty or
// malformed, pack is absent or null, or meta[pack] does not decode into T.
func DecodeMeta[T any](raw json.RawMessage, pack string) (T, bool) {
	var zero, out T
	if len(raw) == 0 {
		return zero, false
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil {
		return zero, false
	}
	b, ok := m[pack]
	if !ok || len(b) == 0 || bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		return zero, false
	}
	if json.Unmarshal(b, &out) != nil {
		return zero, false
	}
	return out, true
}

// MetaString is meta[pack][key] when it is a string, else "".
func MetaString(raw json.RawMessage, pack, key string) string {
	m, ok := DecodeMeta[map[string]any](raw, pack)
	if !ok {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

// MetaMap is the packs of raw, an empty map when there are none. Writers
// edit one pack and marshal the map back, keeping the others as they were.
func MetaMap(raw json.RawMessage) map[string]json.RawMessage {
	m := map[string]json.RawMessage{}
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &m)
	}
	return m
}

// Names of the built-in meta packs the controller and its subsystem
// packages read by name (config.BuiltinMetaPacks lists all of them).
const (
	MetaRun        = "run"        // an escalation ticket's link to its run
	MetaPool       = "pool"       // a pool quarantine escalation
	MetaHook       = "hook"       // a guardrail approval
	MetaDesk       = "desk"       // Desk's attention chat, summary and context
	MetaQuestion   = "question"   // a question ticket
	MetaEscalation = "escalation" // an escalation ticket's chat
	MetaRequester  = "requester"  // a run's and its steps' requester, {user}
)

// RequesterOf is the person a run or step was started for, "" if none.
func RequesterOf(meta json.RawMessage) string { return MetaString(meta, MetaRequester, "user") }
