package automation

import (
	"encoding/json"
	"errors"
	"math"
	"slices"

	"go.starlark.net/starlark"
)

func checkCapabilityGrant(name string, options Options) error {
	switch name {
	case "http.get", "http.post", "http.request":
		if !options.AllowHTTP {
			return errors.New("HTTP capability is disabled by host")
		}
	case "github.get", "github.post", "github.patch", "github.put", "github.delete", "github.graphql":
		if options.GitHub == nil {
			return errors.New("github capability is disabled by host")
		}
	case "linear.graphql":
		if options.Linear == nil {
			return errors.New("linear capability is disabled by host")
		}
	case "shell":
		if !options.AllowShell {
			return errors.New("shell capability is disabled by host")
		}
	case "jev":
		if !options.Jev.Enabled {
			return errors.New("jev capability is disabled by host")
		}
	case "tickets", "runs", "sessions":
		if options.Tickets == nil {
			return errors.New("store reads are unavailable in this host")
		}
	default:
		return errors.New("unknown recorded capability")
	}
	return nil
}

// isCanonicalJSON reports whether v already uses only exact JSON-shaped Go
// values (no integral float64, structs or typed maps), so ToValue reproduces
// the same Starlark values without re-decoding encoded JSON.
func isCanonicalJSON(v any) bool {
	switch v := v.(type) {
	case nil, bool, string, int64, uint64, json.Number:
		return true
	case float64:
		return !math.IsNaN(v) && !math.IsInf(v, 0) && math.Trunc(v) != v
	case []any:
		return !slices.ContainsFunc(v, func(item any) bool { return !isCanonicalJSON(item) })
	case map[string]any:
		for _, item := range v {
			if !isCanonicalJSON(item) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// restore accepts only completed, unredacted results chosen by the host. The
// host must match invocation/source identity, capability, index and InputDigest,
// and return an error for unknown outcomes. This package stores no call history.
func (inv *invocation) restore(name string, cached any, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	options := inv.engine.options
	if err := checkCapabilityGrant(name, options); err != nil {
		return nil, err
	}
	isResponse := responseCapability(name)
	if isResponse {
		if fields, ok := cached.(map[string]any); ok && checkKeys(fields, "", "status_code", "body", "headers") == nil {
			return restoreHTTPResponse(fields, options)
		}
	}
	limit := options.Limits.DataBytes
	if isResponse {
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
	value := cached
	if !isCanonicalJSON(cached) {
		value, err = DecodeJSON(encoded)
		if err != nil {
			return nil, errors.New("invalid recorded capability result JSON")
		}
	}
	if name == "tickets" || name == "runs" || name == "sessions" {
		if _, ok := value.([]any); !ok {
			return nil, errors.New("recorded capability result does not match its capability contract")
		}
		return ToValue(value, options.Limits.DataBytes)
	}
	fields, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("recorded capability result must be an object")
	}
	switch {
	case isResponse:
		return restoreHTTPResponse(fields, options)
	case name == "shell":
		return restoreCommand(fields, options)
	default:
		return ToValue(fields, options.Limits.DataBytes)
	}
}
