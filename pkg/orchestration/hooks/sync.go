package hooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Sync handlers (guard hooks) run while a caller waits.
// Each call gets an invocation record so automation show lists its
// capability calls; nothing replays or retries it.
const (
	SyncRunning = "sync_running"
	SyncDone    = "sync_done"
	SyncFailed  = "sync_failed"
)

// Sync runs program's handler for name (for example "hooks.action") with
// args and journals the call.
func (c *Engine) Sync(ctx context.Context, name string, p *Program, timeout time.Duration, args ...any) (automation.Result, error) {
	col, err := c.store.Collection(ctx, hookInvocations)
	if err != nil {
		return automation.Result{}, err
	}
	nonce := make([]byte, 8)
	_, _ = rand.Read(nonce)
	in := Invocation{AcceptedAt: c.now(), Sync: name, Entry: p.entry, Digest: p.Digest()}
	in.Public = c.hookInvocationPublic(in)
	data, err := json.Marshal(in)
	if err != nil {
		return automation.Result{}, err
	}
	key := hookKey("sync/" + name + "/" + in.AcceptedAt.Format(time.RFC3339Nano) + "/" + hex.EncodeToString(nonce))
	rec, _, err := col.Put(ctx, store.Record{Key: key, State: SyncRunning, Value: data})
	if err != nil {
		return automation.Result{}, err
	}
	callCtx := context.WithValue(ctx, hookCallContextKey{}, hookCallContext{engine: c, invocation: rec.Key, attempt: rec.Attempts, now: in.AcceptedAt})
	result, runErr := p.engine.Call(callCtx, p.entry, timeout, args...)
	in.Output, in.Decisions = result.Logs, result.Decisions
	in.ResultMetadata, in.ResultOutput = &result.Metadata, result.Output
	state := SyncDone
	if runErr == nil && len(result.Actions) > 0 {
		runErr = errSyncActions
	}
	if runErr != nil {
		state, in.Error = SyncFailed, c.hookAuditText(runErr.Error())
	}
	in.Public = c.hookInvocationPublic(in)
	terminal, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if current, err := col.Get(terminal, rec.Key); err == nil {
		_, _ = c.saveHook(terminal, col, current, in, state)
	}
	return result, runErr
}

var errSyncActions = errors.New("a guard or desk handler returns data, not actions")

// PruneSync deletes sync invocations last updated before cutoff (a
// running one that old was cut short by a restart),
// with their calls and call artifacts, at most limit at a time. Callback
// and step journals stay: they back replay and run history.
func (c *Engine) PruneSync(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	col, err := c.store.Collection(ctx, hookInvocations)
	if err != nil {
		return 0, err
	}
	calls, err := c.store.Collection(ctx, hookCalls)
	if err != nil {
		return 0, err
	}
	records, err := col.List(ctx, store.RecordFilter{States: []string{SyncRunning, SyncDone, SyncFailed}, UpdatedBefore: cutoff, Limit: limit})
	if err != nil || len(records) == 0 {
		return 0, err
	}
	keys := make([]string, 0, len(records))
	for _, rec := range records {
		recorded, err := calls.List(ctx, store.RecordFilter{Where: map[string]string{"invocation": rec.Key}, Limit: hookAuditCalls * 5})
		if err != nil {
			return 0, err
		}
		for _, call := range recorded {
			var v hookCallRecord
			if DecodeJSON(call.Value, &v) == nil && v.Artifact != "" {
				_ = os.Remove(v.Artifact)
			}
		}
		if _, err := calls.Delete(ctx, store.RecordFilter{Where: map[string]string{"invocation": rec.Key}}); err != nil {
			return 0, err
		}
		keys = append(keys, rec.Key)
	}
	return col.Delete(ctx, store.RecordFilter{Keys: keys})
}

// GuardEvent is the JSON a guardrail hook receives on stdin.
type GuardEvent struct {
	On      string          `json:"on"`
	Action  string          `json:"action,omitempty"`
	Target  string          `json:"target,omitempty"`
	Detail  string          `json:"detail,omitempty"`
	Session string          `json:"session,omitempty"`
	Pool    string          `json:"pool,omitempty"`
	Project string          `json:"project,omitempty"`
	Ticket  *domain.Ticket  `json:"ticket,omitempty"`
	Extra   json.RawMessage `json:"extra,omitempty"`
}

// Answer is a guardrail decision, interpreted by the host's admission policy.
type Answer struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason"`
}

// CommandResult separates process outcomes from host-specific sandbox execution.
type CommandResult struct {
	Output   []byte
	Stderr   string
	ExitCode int
	Signal   string
}

func (r CommandResult) failure() error {
	if r.ExitCode == 0 && r.Signal == "" {
		return nil
	}
	exit := fmt.Sprint(r.ExitCode)
	if r.Signal != "" {
		exit = "signal " + r.Signal
	}
	return fmt.Errorf("exited %s: %s", exit, strings.TrimSpace(r.Stderr))
}

// Executor runs a command using host-owned process groups and pool isolation.
type Executor interface {
	ExecuteHook(context.Context, string, string, []byte) (CommandResult, error)
}

// Runner handles legacy hook protocols independently of sandbox mechanics.
type Runner struct {
	Dir      string
	After    func(time.Duration) <-chan time.Time
	Executor Executor
}

// Run fails closed on a timeout, command failure, or unreadable answer.
func (r Runner) Run(ctx context.Context, h config.Hook, ev GuardEvent) Answer {
	in, err := json.Marshal(ev)
	if err != nil {
		return Answer{domain.GuardDeny, "hook event: " + err.Error()}
	}
	timeout := config.Duration(h.Timeout, 30*time.Second)
	if h.URL != "" {
		p := hookPost{url: h.URL, secret: h.SecretFile.In(r.Dir), timeout: timeout, retry: h.Retry, after: r.After}
		out, err := p.do(ctx, in)
		if err != nil {
			return Answer{domain.GuardDeny, "hook " + h.URL + ": " + err.Error()}
		}
		return parseHookAnswer(out)
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result, err := r.Executor.ExecuteHook(ctx, h.Command, ev.Pool, in)
	if ctx.Err() != nil {
		return Answer{domain.GuardDeny, "hook timed out: " + h.Command}
	}
	if err != nil {
		return Answer{domain.GuardDeny, "hook: " + err.Error()}
	}
	if err := result.failure(); err != nil {
		return Answer{domain.GuardDeny, "hook " + err.Error()}
	}
	return parseHookAnswer(result.Output)
}

// Admission runs one admitted event's command or signed HTTP transport.
func (r Runner) Admission(ctx context.Context, h config.AdmissionHook, body []byte, delivery string) ([]byte, error) {
	timeout := config.Duration(h.Timeout, 30*time.Second)
	if h.URL != "" {
		p := hookPost{url: h.URL, secret: h.SecretFile.In(r.Dir), timeout: timeout, retry: h.Retry, after: r.After, headers: map[string]string{"X-Jobshop-Delivery": delivery}}
		out, err := p.do(ctx, body)
		return bytes.TrimSpace(out), err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result, err := r.Executor.ExecuteHook(ctx, h.Command, "", body)
	if ctx.Err() != nil {
		return nil, fmt.Errorf("timed out after %s", timeout)
	}
	if err != nil {
		return nil, err
	}
	if err := result.failure(); err != nil {
		return nil, err
	}
	return bytes.TrimSpace(result.Output), nil
}

func parseHookAnswer(out []byte) Answer {
	out = bytes.TrimSpace(out)
	if len(out) == 0 {
		return Answer{Decision: domain.GuardAllow}
	}
	var a Answer
	if err := json.Unmarshal(out, &a); err != nil {
		return Answer{domain.GuardDeny, "hook answer is not JSON: " + err.Error()}
	}
	switch a.Decision {
	case domain.GuardAllow, domain.GuardDeny, domain.GuardAskHuman:
		return a
	}
	return Answer{domain.GuardDeny, fmt.Sprintf("hook decision %q is not allow, deny or ask_human", a.Decision)}
}

var hookHTTP = telemetry.HTTPClient("hook", 24*time.Hour)

// hookPost is one url hook call (#348 admission, #188 guardrail): a
// signed JSON POST, retried per its retry settings.
type hookPost struct {
	url     string
	secret  config.Secret // already resolved against the root dir
	headers map[string]string
	timeout time.Duration // per try
	retry   config.HTTPRetry
	// after waits between tries; nil is time.After. Tests pass a clock.
	after func(time.Duration) <-chan time.Time
}

// errHookTimeout marks a try that ran out of its timeout.
var errHookTimeout = errors.New("timed out")

// do posts body and returns the response body of the first 2xx answer.
// A transport error, a timeout, 429 or 5xx is retried; any other status
// is final. The error names the last failure and how many tries ran.
func (p hookPost) do(ctx context.Context, body []byte) ([]byte, error) {
	secret, err := config.ReadSecret(ctx, p.secret)
	if err != nil {
		return nil, fmt.Errorf("secret: %w", err)
	}
	secret = bytes.TrimSpace(secret)
	after := p.after
	if after == nil {
		after = time.After
	}
	tries := p.retry.Tries()
	var last error
	for n := 1; n <= tries; n++ {
		out, wait, retry, err := p.try(ctx, secret, body)
		if err == nil {
			return out, nil
		}
		last = err
		if !retry || n == tries || ctx.Err() != nil {
			break
		}
		if wait <= 0 {
			wait = p.retry.Wait(n + 1)
		}
		select {
		case <-after(min(wait, p.retry.Limit())):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if tries > 1 {
		return nil, fmt.Errorf("%w (after %d tries)", last, tries)
	}
	return nil, last
}

// try is one POST. retry reports whether the failure may succeed later;
// wait is the server's Retry-After, or 0.
func (p hookPost) try(ctx context.Context, secret, body []byte) (out []byte, wait time.Duration, retry bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(telemetry.WithRoute(ctx, "/hook"), http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return nil, 0, false, err
	}
	reqID := make([]byte, 16)
	_, _ = rand.Read(reqID)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Jobshop-Request-Id", hex.EncodeToString(reqID))
	req.Header.Set("X-Jobshop-Signature-256", hookSignature(secret, body))
	for k, v := range p.headers {
		req.Header.Set(k, v)
	}
	resp, err := hookHTTP.Do(req)
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return nil, 0, true, fmt.Errorf("%w after %s", errHookTimeout, p.timeout)
		}
		return nil, 0, true, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err = io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return nil, 0, true, err
	}
	if resp.StatusCode/100 == 2 {
		return out, 0, false, nil
	}
	err = fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out[:min(len(out), 200)])))
	retry = resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
	return nil, RetryAfter(resp.Header.Get("Retry-After"), time.Now()), retry, err
}

// RetryAfter parses a Retry-After header: seconds or an HTTP date. Zero
// when absent, malformed or already past.
func RetryAfter(h string, now time.Time) time.Duration {
	if h == "" {
		return 0
	}
	if n, err := strconv.Atoi(strings.TrimSpace(h)); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	if t, err := http.ParseTime(h); err == nil && t.After(now) {
		return t.Sub(now)
	}
	return 0
}

// hookSignature is the X-Jobshop-Signature-256 value for body.
func hookSignature(secret, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}
