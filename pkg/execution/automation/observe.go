package automation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.starlark.net/starlark"
	"go.starlark.net/starlarkstruct"
)

func capability(name string, call Call) *starlark.Builtin {
	return starlark.NewBuiltin(name, func(t *starlark.Thread, fn *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		inv, err := active(t)
		if err != nil {
			return nil, err
		}
		inv.calls++
		if inv.calls > inv.engine.options.Limits.Calls {
			return nil, errors.New("hook capability call limit exceeded")
		}
		inv.externalStarted, inv.externalCompleted = false, false
		inv.captureHeaders(name, args, kwargs)
		options := inv.engine.options
		invoke := func() (starlark.Value, error) {
			// An observer may cancel the invocation before external work starts.
			if err := inv.ctx.Err(); err != nil {
				return nil, err
			}
			return call(inv, fn, args, kwargs)
		}
		if options.Observe == nil && options.Replay == nil {
			return invoke()
		}
		budget := &dataBudget{remaining: options.Limits.DataBytes}
		inputs, err := budget.decode(args, 0)
		if err != nil {
			return nil, err
		}
		keywords, err := budget.pairs(kwargs, 0)
		if err != nil {
			return nil, err
		}
		raw := map[string]any{"args": inputs, "kwargs": keywords}
		encoded, err := json.Marshal(raw)
		if err != nil || len(encoded) > options.Limits.DataBytes {
			return nil, errors.New("capability input byte limit exceeded")
		}
		digest := sha256.Sum256(encoded)
		started := time.Now()
		redactedInputs, _ := inv.redact(raw)
		observation := Observation{Index: inv.calls, Phase: "started", Capability: name, InputDigest: hex.EncodeToString(digest[:]), Inputs: redactedInputs.(map[string]any), StartedAt: started.UTC()}
		if options.Replay != nil {
			cached, found, err := options.Replay(inv.ctx, observation)
			if err != nil {
				// The cause is in the message so the host's failure log and
				// the invocation record show why the lookup failed.
				return nil, fmt.Errorf("capability recorded-result lookup failed: %w: reconcile the recorded outcome before retrying", err)
			}
			if found {
				return inv.restore(name, cached, args, kwargs)
			}
		}
		if options.Observe != nil {
			if err := options.Observe(inv.ctx, observation); err != nil {
				return nil, errors.New("capability observation failed before execution")
			}
		}
		result, callErr := invoke()
		finished := time.Now()
		observation.FinishedAt, observation.Duration = finished.UTC(), finished.Sub(started)
		observation.Phase = "completed"
		if callErr != nil {
			observation.Phase = "failed"
			if inv.externalStarted && !inv.externalCompleted {
				observation.Phase = "unknown"
			}
			observation.Error = inv.redactString(callErr.Error())
		} else {
			data, err := observedResult(name, result, options.Limits)
			if err != nil {
				return nil, errors.New("capability result observation exceeded structured data limit: external outcome may be ambiguous")
			}
			observation.Result, observation.Redacted = inv.redact(data)
		}
		if options.Observe != nil {
			if err := options.Observe(inv.ctx, observation); err != nil {
				return nil, errors.New("capability observation failed after execution: external outcome may be ambiguous")
			}
		}
		return result, callErr
	})
}

func observedResult(capability string, value starlark.Value, limits Limits) (any, error) {
	if structure, ok := value.(*starlarkstruct.Struct); ok {
		isHTTP := responseCapability(capability)
		var body string
		dict := starlark.NewDict(0)
		for _, name := range structure.AttrNames() {
			attr, err := structure.Attr(name)
			if err != nil {
				return nil, err
			}
			if _, callable := attr.(starlark.Callable); callable {
				continue
			}
			if isHTTP && name == "text" {
				continue
			}
			if isHTTP && name == "body" {
				var ok bool
				body, ok = starlark.AsString(attr)
				if !ok || len(body) > limits.OutputBytes {
					return nil, errors.New("HTTP observation body byte limit exceeded")
				}
				continue
			}
			if err := dict.SetKey(starlark.String(name), attr); err != nil {
				return nil, err
			}
		}
		data, err := FromValue(dict, limits.DataBytes)
		if err != nil {
			return nil, err
		}
		if isHTTP {
			// Body is charged once against OutputBytes, not again as text or JSON escapes.
			data.(map[string]any)["body"] = body
		}
		return data, nil
	}
	return FromValue(value, limits.DataBytes)
}

func sensitiveHeader(name string) bool {
	switch strings.ToLower(name) {
	case "authorization", "proxy-authorization", "cookie", "set-cookie", "x-api-key":
		return true
	default:
		return false
	}
}

func (inv *invocation) captureHeaders(name string, args starlark.Tuple, kwargs []starlark.Tuple) {
	index := 1
	switch name {
	case "http.get", "http.post":
	case "http.request":
		index = 2
	default:
		return
	}
	headers, ok := Argument(args, kwargs, "headers", index).(*starlark.Dict)
	if !ok {
		return
	}
	for _, header := range headers.Items() {
		key, _ := starlark.AsString(header[0])
		value, ok := starlark.AsString(header[1])
		if !ok || !sensitiveHeader(key) {
			continue
		}
		inv.callSecrets = append(inv.callSecrets, headerSecrets(key, value)...)
	}
}

func headerSecrets(name, value string) []string {
	if value == "" {
		return nil
	}
	out := []string{value}
	if strings.EqualFold(name, "cookie") || strings.EqualFold(name, "set-cookie") {
		for _, part := range strings.Split(value, ";") {
			if _, secret, ok := strings.Cut(strings.TrimSpace(part), "="); ok && secret != "" {
				out = append(out, secret)
			}
		}
	} else if _, secret, ok := strings.Cut(value, " "); ok && secret != "" {
		out = append(out, secret)
	}
	return out
}

func (inv *invocation) redactString(s string) string {
	out, _ := inv.redact(s)
	return out.(string)
}

func (inv *invocation) redact(value any) (any, bool) {
	secrets := append([]string{}, inv.callSecrets...)
	if key := inv.engine.options.Jev.APIKey; key != "" {
		secrets = append(secrets, key)
	}
	for _, credential := range inv.engine.options.Auth {
		secrets = append(secrets, credential.Secrets...)
		for name, secret := range credential.Headers {
			secrets = append(secrets, headerSecrets(name, secret)...)
		}
	}
	changed := false
	var walk func(any) any
	walk = func(value any) any {
		switch value := value.(type) {
		case string:
			orig := value
			for _, secret := range secrets {
				if secret != "" {
					value = strings.ReplaceAll(value, secret, "[redacted]")
				}
			}
			if value != orig {
				changed = true
			}
			return value
		case map[string]any:
			out := make(map[string]any, len(value))
			for key, item := range value {
				if sensitiveHeader(key) {
					if item != "[redacted]" {
						changed = true
					}
					out[key] = "[redacted]"
				} else {
					out[walk(key).(string)] = walk(item)
				}
			}
			return out
		case []any:
			out := make([]any, len(value))
			for i, item := range value {
				out[i] = walk(item)
			}
			return out
		default:
			return value
		}
	}
	return walk(value), changed
}

func (inv *invocation) safeError(err error) error {
	var eval *starlark.EvalError
	if errors.As(err, &eval) {
		return diagnostic(&starlark.EvalError{Msg: inv.redactString(eval.Msg), CallStack: eval.CallStack})
	}
	message := inv.redactString(err.Error())
	if message == err.Error() {
		return err
	}
	return errors.New(message)
}

// responseCapability: the call returns an http response struct, whose body
// is observed once and whose json() method is rebuilt on replay.
func responseCapability(name string) bool {
	switch name {
	case "http.get", "http.post", "http.request", "github.get", "github.post", "github.patch", "github.put", "github.delete":
		return true
	}
	return false
}
