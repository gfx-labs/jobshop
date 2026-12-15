package automation

import (
	"encoding/json"
	"errors"

	"go.starlark.net/starlark"
)

// restore accepts only completed, unredacted results chosen by the host. The
// host must match invocation/source identity, capability, index and InputDigest,
// and return an error for unknown outcomes. This package stores no call history.
func (inv *invocation) restore(name string, cached any, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	options := inv.engine.options
	limit := options.Limits.DataBytes
	if responseCapability(name) {
		// JSON can escape each raw body byte to six bytes. Metadata has its own bound.
		maxInt := int(^uint(0) >> 1)
		if options.Limits.OutputBytes > (maxInt-limit)/6 {
			limit = maxInt
		} else {
			limit += 6 * options.Limits.OutputBytes
		}
	}
	encoded, err := json.Marshal(cached)
	if err != nil || len(encoded) > limit {
		return nil, errors.New("recorded capability result byte limit exceeded")
	}
	if name == "jev" {
		return restoreJev(inv, encoded, args, kwargs)
	}
	value, err := DecodeJSON(encoded)
	if err != nil {
		return nil, errors.New("invalid recorded capability result JSON")
	}
	switch name {
	case "tickets", "runs", "sessions":
		return restoreTickets(value, options)
	}
	fields, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("recorded capability result must be an object")
	}
	switch name {
	case "http.get", "http.post":
		return restoreHTTP(fields, options)
	case "github.get", "github.post", "github.patch", "github.put", "github.delete":
		if options.GitHub == nil {
			return nil, errors.New("github capability is disabled by host")
		}
		return restoreHTTPResponse(fields, options)
	case "shell":
		return restoreCommand(fields, options)
	case "github.graphql":
		if options.GitHub == nil {
			return nil, errors.New("github capability is disabled by host")
		}
		return ToValue(fields, options.Limits.DataBytes)
	case "linear.graphql":
		if options.Linear == nil {
			return nil, errors.New("linear capability is disabled by host")
		}
		return ToValue(fields, options.Limits.DataBytes)
	default:
		return nil, errors.New("unknown recorded capability")
	}
}
