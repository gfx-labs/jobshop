package automation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.starlark.net/starlark"
	"go.starlark.net/starlarkstruct"

	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// Limits are host ceilings. Zero values select bounded defaults in the engine.
type Limits struct {
	Duration    time.Duration
	Steps       uint64
	OutputBytes int
	SourceBytes int
	Modules     int
	DataBytes   int
	Actions     int
	Calls       int
}

// Credential is host-owned and never made available as a script value.
type Credential struct {
	Origins []string
	Headers map[string]string
	Secrets []string
}

// JevOptions names a full Decisions endpoint, not a service base URL.
type JevOptions struct {
	Enabled  bool
	Endpoint string
	APIKey   string
}

// Options grants host capabilities. Shell runs as the controller OS user and is
// not an agent sandbox. HTTP permits private networks.
type Options struct {
	Limits    Limits
	AllowHTTP bool
	Auth      map[string]Credential
	// ResolveAuth, when set, dynamically resolves an HTTP credential handle
	// not found in Auth (for example, a configured identity token). Returned
	// header values and secrets are redacted from logs and observations, and
	// destination origins are still enforced.
	ResolveAuth func(ctx context.Context, name string) (Credential, error)
	AllowShell  bool
	ShellDir    string
	ShellEnv    []string
	Jev         JevOptions
	// GitHub, when set, enables the github built-in: it returns the host's
	// client for the identity covering repo.
	GitHub GitHubClient
	// Linear, when set, enables the linear built-in: it returns the host's
	// client for the identity covering a team key.
	Linear LinearClient
	// Tickets, when set, enables the read-only tickets, runs and sessions
	// built-ins over the controller's store.
	Tickets TicketReader
	// Now is time.now() in scripts; nil is the wall clock. A host pins it per
	// invocation so a retried callback sees the same time.
	Now func(context.Context) time.Time
	// Exec, when set, runs shell's argv instead of a direct child process: a
	// step function's shell runs in its pool's sandbox and worktree.
	Exec    Exec
	Observe Observer
	// Replay may reuse a completed, unredacted result. The host must bind source,
	// invocation, capability, index and InputDigest, and reject unknown outcomes.
	Replay func(context.Context, Observation) (any, bool, error)
}

// TicketQuery is a tickets() read. Meta keys are "pack.key".
type TicketQuery struct {
	Kind     string
	Statuses []string
	Project  string
	Pool     string
	Label    string
	Workflow string
	Key      string
	State    string
	Parent   string
	Holder   string
	Meta     map[string]string
	Order    string
	Limit    int
	// Comments adds a "comments" list, oldest first, to every result.
	Comments bool
	// Ready keeps claimable tickets only (store.Filter.Ready): open, not
	// deferred, waiting or blocked, as a trigger's ready_below counts.
	Ready bool
}

// TicketReader returns matching tickets as JSON-shaped maps.
type TicketReader func(ctx context.Context, q TicketQuery) ([]any, error)

// GitHubClient returns the client for owner/repo. An empty repo asks for
// any identity, which a github-token identity answers. The client mints its
// token per request and reports it through the context's apicall.Observer.
type GitHubClient func(ctx context.Context, repo string) (*github.Client, error)

// LinearClient returns the client for a Linear team key. An empty team asks
// for the only Linear identity. The client mints its token per request and
// reports it through the context's apicall.Observer.
type LinearClient func(ctx context.Context, team string) (*linear.Client, error)

// ExecRequest is one shell call after argument validation. Dir is empty when
// the script set no cwd, so the host picks its own default.
type ExecRequest struct {
	Argv   []string
	Dir    string
	Env    map[string]string
	Stdout io.Writer
	Stderr io.Writer
}

// Exec runs one command and returns its exit code. A nonzero exit is not an
// error; an error means the command did not run or did not finish.
type Exec func(context.Context, ExecRequest) (int, error)

// Decision is local audit evidence. Reason describes validation or fallback, not
// an invented upstream model explanation. Jev never authorizes privileged work.
type Decision struct {
	Choice     string   `json:"choice"`
	Reason     string   `json:"reason"`
	Defaulted  bool     `json:"defaulted"`
	Confidence *float64 `json:"confidence"`
}

// Observation records an ordered capability attempt, not proof of an external
// effect. Index is invocation-local. An unknown outcome must be reconciled before
// retrying. Inputs are redacted, while InputDigest identifies their original data.
type Observation struct {
	Index       int            `json:"index"`
	Phase       string         `json:"phase"`
	Capability  string         `json:"capability"`
	InputDigest string         `json:"input_digest"`
	Inputs      map[string]any `json:"inputs"`
	Result      any            `json:"result,omitempty"`
	Error       string         `json:"error,omitempty"`
	StartedAt   time.Time      `json:"started_at"`
	FinishedAt  time.Time      `json:"finished_at,omitzero"`
	Duration    time.Duration  `json:"duration_ns,omitempty"`
	Redacted    bool           `json:"redacted,omitempty"`
}

// Observer is called synchronously outside any controller lock. It may reject a
// call before execution. Failure after execution does not undo external effects.
type Observer func(context.Context, Observation) error

// Host supplies invocation state without exposing the engine to capabilities.
// Options are normalized by the engine and must not be mutated by a capability.
// MarkStarted and MarkCompleted delimit external work for unknown-outcome tracking.
type Host interface {
	Context() context.Context
	Options() Options
	MarkStarted()
	MarkCompleted()
	RecordDecision(Decision)
	// AddSecret redacts a credential obtained during the call from logs,
	// errors and observations of the rest of the invocation.
	AddSecret(string)
}

// Call is a capability implementation invoked after the engine's admission checks.
type Call func(Host, *starlark.Builtin, starlark.Tuple, []starlark.Tuple) (starlark.Value, error)

// CallContext bounds a capability timeout by the host's invocation ceiling.
func CallContext(host Host, timeout string) (context.Context, context.CancelFunc, error) {
	duration := host.Options().Limits.Duration
	if timeout != "" {
		parsed, err := time.ParseDuration(timeout)
		if err != nil || parsed <= 0 {
			return nil, nil, errors.New("timeout must be a positive duration string")
		}
		duration = min(duration, parsed)
	}
	ctx, cancel := context.WithTimeout(host.Context(), duration)
	return ctx, cancel, nil
}

// ReadBounded refuses output beyond the host byte ceiling.
func ReadBounded(reader io.Reader, limit int) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, int64(limit)+1))
	if err != nil {
		return nil, errors.New("could not read bounded output")
	}
	if len(data) > limit {
		return nil, errors.New("output byte limit exceeded")
	}
	return data, nil
}

// DecodeJSON retains exact numbers and rejects trailing JSON values.
func DecodeJSON(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected trailing JSON data")
	}
	return value, nil
}

// Argument finds an unpacked argument without converting its structured data.
func Argument(args starlark.Tuple, kwargs []starlark.Tuple, name string, index int) starlark.Value {
	for _, pair := range kwargs {
		if key, _ := starlark.AsString(pair[0]); key == name {
			return pair[1]
		}
	}
	if index < len(args) {
		return args[index]
	}
	return starlark.None
}

// RecordedInt accepts only an exact JSON integer in the host int range.
func RecordedInt(value any) (int, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	integer, err := strconv.Atoi(string(number))
	return integer, err == nil
}

// recordedInt accepts an exact integer from JSON-decoded or in-memory recorded values.
func recordedInt(value any) (int, bool) {
	switch v := value.(type) {
	case json.Number:
		return RecordedInt(v)
	case int:
		return v, true
	case int64:
		return int(v), int64(int(v)) == v
	case float64:
		const maxExact = min(1<<53, math.MaxInt)
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v || v < -maxExact || v > maxExact {
			return 0, false
		}
		return int(v), true
	default:
		return 0, false
	}
}

// Conversion budgets also reject cyclic input/output without walking indefinitely.
type dataBudget struct{ remaining int }

func (b *dataBudget) take(size, depth int) error {
	b.remaining -= size + 1
	if b.remaining < 0 || depth > 64 {
		return errors.New("structured data byte/depth limit exceeded")
	}
	return nil
}

// ToValue encodes host data with a bounded structural budget.
func ToValue(value any, limit int) (starlark.Value, error) {
	return (&dataBudget{remaining: limit}).encode(reflect.ValueOf(value), 0)
}

// Arguments encodes invocation arguments against one shared structural budget.
func Arguments(args []any, limit int) (starlark.Tuple, error) {
	values := make(starlark.Tuple, len(args))
	budget := &dataBudget{remaining: limit}
	for i, arg := range args {
		value, err := budget.encode(reflect.ValueOf(arg), 0)
		if err != nil {
			return nil, fmt.Errorf("argument %d: %w", i, err)
		}
		values[i] = value
	}
	return values, nil
}

func (b *dataBudget) encode(v reflect.Value, depth int) (starlark.Value, error) {
	if err := b.take(0, depth); err != nil {
		return nil, err
	}
	if !v.IsValid() {
		return starlark.None, nil
	}
	if v.Kind() == reflect.Interface || v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return starlark.None, nil
		}
		return b.encode(v.Elem(), depth+1)
	}
	if v.Type() == reflect.TypeFor[json.Number]() {
		n := v.Interface().(json.Number)
		if i, err := n.Int64(); err == nil {
			return starlark.MakeInt64(i), nil
		}
		if !strings.ContainsAny(string(n), ".eE") {
			u, err := strconv.ParseUint(string(n), 10, 64)
			if err != nil {
				return nil, errors.New("JSON integer exceeds 64-bit structured data range")
			}
			return starlark.MakeUint64(u), nil
		}
		f, err := n.Float64()
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return nil, errors.New("invalid JSON number")
		}
		return starlark.Float(f), nil
	}
	switch v.Kind() {
	case reflect.Bool:
		return starlark.Bool(v.Bool()), nil
	case reflect.String:
		if err := b.take(len(v.String()), depth); err != nil {
			return nil, err
		}
		return starlark.String(v.String()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return starlark.MakeInt64(v.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return starlark.MakeUint64(v.Uint()), nil
	case reflect.Float32, reflect.Float64:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("non-finite number")
		}
		return starlark.Float(f), nil
	case reflect.Slice, reflect.Array:
		values := make([]starlark.Value, 0, min(v.Len(), b.remaining))
		for i := 0; i < v.Len(); i++ {
			value, err := b.encode(v.Index(i), depth+1)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
		return starlark.NewList(values), nil
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			return nil, errors.New("structured map keys must be strings")
		}
		keys := v.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
		dict := starlark.NewDict(0)
		for _, key := range keys {
			if err := b.take(len(key.String()), depth); err != nil {
				return nil, err
			}
			value, err := b.encode(v.MapIndex(key), depth+1)
			if err != nil {
				return nil, err
			}
			if err := dict.SetKey(starlark.String(key.String()), value); err != nil {
				return nil, err
			}
		}
		return dict, nil
	case reflect.Struct:
		attrs := make(starlark.StringDict)
		for i := 0; i < v.NumField(); i++ {
			field := v.Type().Field(i)
			if !field.IsExported() {
				continue
			}
			name := strings.Split(field.Tag.Get("json"), ",")[0]
			if name == "-" {
				continue
			}
			if name == "" {
				name = strings.ToLower(field.Name[:1]) + field.Name[1:]
			}
			if err := b.take(len(name), depth); err != nil {
				return nil, err
			}
			value, err := b.encode(v.Field(i), depth+1)
			if err != nil {
				return nil, err
			}
			attrs[name] = value
		}
		return starlarkstruct.FromStringDict(starlark.String(v.Type().Name()), attrs), nil
	default:
		return nil, fmt.Errorf("unsupported structured data type %s", v.Type())
	}
}

func fromValueJSON(value starlark.Value, limit int) (any, []byte, error) {
	decoded, err := (&dataBudget{remaining: limit}).decode(value, 0)
	if err != nil {
		return nil, nil, err
	}
	encoded, err := json.Marshal(decoded)
	if err != nil {
		return nil, nil, err
	}
	if len(encoded) > limit {
		return nil, nil, errors.New("structured data byte limit exceeded")
	}
	return decoded, encoded, nil
}

// FromValue decodes script data with structural and JSON byte ceilings.
func FromValue(value starlark.Value, limit int) (any, error) {
	decoded, _, err := fromValueJSON(value, limit)
	return decoded, err
}

func encodeJSONBody(value starlark.Value, limit int) ([]byte, error) {
	_, encoded, err := fromValueJSON(value, limit)
	return encoded, err
}

func (b *dataBudget) decode(value starlark.Value, depth int) (any, error) {
	if err := b.take(0, depth); err != nil {
		return nil, err
	}
	switch v := value.(type) {
	case starlark.NoneType:
		return nil, nil
	case starlark.Bool:
		return bool(v), nil
	case starlark.String:
		if err := b.take(len(v), depth); err != nil {
			return nil, err
		}
		return string(v), nil
	case starlark.Int:
		if i, ok := v.Int64(); ok {
			return i, nil
		}
		if u, ok := v.Uint64(); ok {
			return u, nil
		}
		return nil, errors.New("integer exceeds 64-bit structured data range")
	case starlark.Float:
		f := float64(v)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, errors.New("non-finite result number")
		}
		return f, nil
	case *starlark.Dict:
		return b.pairs(v.Items(), depth)
	case *starlark.List:
		return b.sequence(v, depth)
	case starlark.Tuple:
		return b.sequence(v, depth)
	case *starlarkstruct.Struct:
		out := make(map[string]any)
		for _, name := range v.AttrNames() {
			if err := b.take(len(name), depth); err != nil {
				return nil, err
			}
			attr, err := v.Attr(name)
			if err != nil {
				return nil, err
			}
			item, err := b.decode(attr, depth+1)
			if err != nil {
				return nil, err
			}
			out[name] = item
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported result type %s", value.Type())
	}
}

func (b *dataBudget) pairs(items []starlark.Tuple, depth int) (map[string]any, error) {
	out := make(map[string]any, len(items))
	for _, pair := range items {
		key, ok := starlark.AsString(pair[0])
		if !ok {
			return nil, errors.New("result map keys must be strings")
		}
		if err := b.take(len(key), depth); err != nil {
			return nil, err
		}
		item, err := b.decode(pair[1], depth+1)
		if err != nil {
			return nil, err
		}
		out[key] = item
	}
	return out, nil
}

func (b *dataBudget) sequence(v starlark.Indexable, depth int) (any, error) {
	out := make([]any, 0, min(v.Len(), b.remaining))
	for i := 0; i < v.Len(); i++ {
		item, err := b.decode(v.Index(i), depth+1)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}
