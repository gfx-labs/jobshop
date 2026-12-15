package rpc

import (
	"maps"
	"slices"
)

// Spec is one admin method's parameter and result types, as zero values.
// Desk's GET /api/rpc turns them into JSON schemas and cmd/deskgen into
// the JS client's rpc.d.ts (#542). Nil Result means the method answers {}.
type Spec struct {
	Params any
	Result any
}

type empty struct{}

// Specs indexes admin methods by wire name for Desk and client generation.
var Specs = make(map[string]Spec)

func register(name string, params, result any) string {
	if _, exists := Specs[name]; exists {
		panic("duplicate RPC method: " + name)
	}
	Specs[name] = Spec{Params: params, Result: result}
	return name
}

// Methods lists every admin method name, sorted. Desk's generic RPC
// endpoint checks against it (#517).
func Methods() []string {
	return slices.Sorted(maps.Keys(Specs))
}
