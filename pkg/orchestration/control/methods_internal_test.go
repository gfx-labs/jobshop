package control

import (
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// rpc.Methods is what Desk's generic RPC endpoint accepts (#517); it must
// list exactly the methods the controller serves.
func TestRPCMethodsMatchHandlers(t *testing.T) {
	want := slices.Sorted(maps.Keys(methods))
	assert.Equal(t, want, rpc.Methods())
}

// rpc.Specs feeds the client schemas and rpc.d.ts (#542); each
// entry's params must be the type the handler decodes.
func TestRPCSpecsMatchHandlerParams(t *testing.T) {
	for name, m := range methods {
		spec, ok := rpc.Specs[name]
		if !assert.True(t, ok, name) {
			continue
		}
		got := reflect.TypeOf(spec.Params)
		if m.Params.Kind() == reflect.Struct && m.Params.NumField() == 0 {
			assert.Equal(t, 0, got.NumField(), "%s: handler takes no params", name)
			continue
		}
		assert.Equal(t, m.Params, got, name)
	}
}
