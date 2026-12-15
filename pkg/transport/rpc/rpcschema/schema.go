// Package rpcschema describes the admin RPC types for Desk clients
// (#542): a JSON schema per method for GET /api/rpc, and TypeScript
// declarations for rpc.d.ts. Both walk the Go types in rpc.Specs
// by reflection, following encoding/json's field rules.
package rpcschema

import (
	"encoding"
	"encoding/json"
	"path"
	"reflect"
	"strings"
	"time"

	"github.com/invopop/jsonschema"
)

var (
	rawType      = reflect.TypeFor[json.RawMessage]()
	timeType     = reflect.TypeFor[time.Time]()
	durationType = reflect.TypeFor[time.Duration]()
	textType     = reflect.TypeFor[encoding.TextMarshaler]()
)

// field is one JSON object member of a struct.
type field struct {
	name     string
	typ      reflect.Type
	optional bool
}

// fields lists t's JSON members in order, flattening embedded structs
// without a tag the way encoding/json does.
func fields(t reflect.Type) []field {
	var out []field
	for i := range t.NumField() {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		ft := f.Type
		if f.Anonymous && name == "" {
			if ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				out = append(out, fields(ft)...)
				continue
			}
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		opt := strings.Contains(opts, "omitempty") || strings.Contains(opts, "omitzero") || ft.Kind() == reflect.Pointer
		out = append(out, field{name: name, typ: ft, optional: opt})
	}
	return out
}

// Schema returns a JSON schema (draft 2020-12 subset) for v's type.
// Named struct types go in defs and are referenced, so recursive types
// (TraceNode) terminate.
func Schema(v any, defs map[string]any) map[string]any {
	if v == nil {
		return map[string]any{"type": "object"}
	}
	r := jsonschema.Reflector{
		Anonymous: true, AllowAdditionalProperties: true,
		Namer: func(t reflect.Type) string {
			if t.Name() == "" || t.Kind() != reflect.Struct {
				return ""
			}
			return path.Base(t.PkgPath()) + "." + t.Name()
		},
		Mapper: func(t reflect.Type) *jsonschema.Schema {
			if t.Kind() == reflect.Interface {
				return &jsonschema.Schema{Extras: map[string]any{}}
			}
			switch t {
			case rawType:
				return &jsonschema.Schema{Extras: map[string]any{}}
			case durationType:
				return &jsonschema.Schema{Type: "integer", Description: "nanoseconds"}
			}
			return nil
		},
	}
	s := r.Reflect(v)
	for name, d := range s.Definitions {
		defs[name] = d
	}
	if s.Ref != "" {
		return map[string]any{"$ref": s.Ref}
	}
	s.Definitions = nil
	s.Version = ""
	data, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		panic(err)
	}
	return out
}
