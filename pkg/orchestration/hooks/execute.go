package hooks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

type (
	hookCallContextKey struct{}
	hookCallContext    struct {
		engine     *Engine
		invocation string
		attempt    int64
		now        time.Time
		// owner is the configuration key the handler belongs to
		// ("triggers.x", "workflows.x"), so store reads resolve pool and
		// workflow names in its pack instance (#1221).
		owner string
	}
)

type hookCallRecord struct {
	Public      json.RawMessage        `json:"public,omitempty"`
	Invocation  string                 `json:"invocation"`
	Attempt     int64                  `json:"attempt"`
	StartedAt   time.Time              `json:"started_at"`
	FinishedAt  time.Time              `json:"finished_at,omitzero"`
	ElapsedNS   int64                  `json:"elapsed_ns,omitempty"`
	Observation automation.Observation `json:"observation"`
	Artifact    string                 `json:"artifact,omitempty"`
}

func observeHookCall(ctx context.Context, observation automation.Observation) error {
	trace, ok := ctx.Value(hookCallContextKey{}).(hookCallContext)
	if !ok {
		return errors.New("capability call has no durable invocation")
	}
	if observation.Phase != "started" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
	}
	col, err := trace.engine.store.Collection(ctx, hookCalls)
	if err != nil {
		return err
	}
	key := trace.invocation + "/" + strconv.Itoa(observation.Index)
	now := time.Now().UTC()
	if observation.Phase == "started" {
		call := hookCallRecord{Invocation: trace.invocation, Attempt: trace.attempt, StartedAt: now, Observation: observation}
		data, err := trace.engine.hookCallData(call, key)
		if err != nil {
			return err
		}
		prior, created, err := col.Put(ctx, store.Record{Key: key, State: "UNKNOWN", Value: data})
		if err != nil {
			return err
		}
		if !created {
			// A read an earlier attempt started and never finished (a
			// restart killed it) has no effect to reconcile: record this
			// attempt over it.
			if repeatable(observation.Capability) && prior.State != "completed" {
				prior.Value, prior.State = data, "UNKNOWN"
				_, err = col.Update(ctx, prior)
				return err
			}
			return errors.New("capability already observed: reconcile the recorded external outcome before retrying")
		}
		return nil
	}
	rec, err := col.Get(ctx, key)
	if err != nil {
		return err
	}
	var call hookCallRecord
	if err := DecodeJSON(rec.Value, &call); err != nil {
		return err
	}
	call.FinishedAt, call.ElapsedNS, call.Observation = now, now.Sub(call.StartedAt).Nanoseconds(), observation
	data, err := trace.engine.hookCallData(call, key)
	if err != nil {
		return err
	}
	rec.Value, rec.State = data, observation.Phase
	if observation.Phase == "unknown" {
		rec.State = "UNKNOWN"
	}
	_, err = col.Update(ctx, rec)
	return err
}

func (c *Engine) hookCallData(call hookCallRecord, key string) ([]byte, error) {
	call.Public = c.hookCallPublic(call)
	data, err := json.Marshal(call)
	if err != nil {
		return nil, err
	}
	if len(data) <= 64<<10 {
		return data, nil
	}
	dir := filepath.Join(c.root, "automation", "artifacts")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, hookKey(key)+".json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return nil, err
	}
	call.Artifact = path
	call.Observation.Result = nil
	call.Observation.Inputs = nil
	return json.Marshal(call)
}

// repeatable reports whether a capability only reads, so a call that was
// started and never recorded as finished may run again without
// reconciliation. http.get is not listed: an arbitrary URL may have effects
// (TestHookInterruptedExternalCallRemainsUnknownAcrossRestart).
func repeatable(capability string) bool {
	switch capability {
	case "github.get", "tickets", "runs", "sessions":
		return true
	}
	return false
}

func replayHookCall(ctx context.Context, observation automation.Observation) (any, bool, error) {
	trace, ok := ctx.Value(hookCallContextKey{}).(hookCallContext)
	if !ok {
		return nil, false, errors.New("missing durable invocation")
	}
	col, err := trace.engine.store.Collection(ctx, hookCalls)
	if err != nil {
		return nil, false, err
	}
	key := trace.invocation + "/" + strconv.Itoa(observation.Index)
	rec, err := col.Get(ctx, key)
	if errors.Is(err, domain.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var call hookCallRecord
	if err := DecodeJSON(rec.Value, &call); err != nil {
		return nil, false, err
	}
	if rec.State != "completed" {
		// A restart between a read's start and its result leaves it unknown.
		// Asking again changes nothing outside, so run it (#1380).
		if repeatable(observation.Capability) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("recorded external outcome is %s: it is unknown or failed", rec.State)
	}
	if call.Artifact != "" {
		file, err := os.Open(call.Artifact)
		if err != nil {
			return nil, false, err
		}
		data, readErr := io.ReadAll(io.LimitReader(file, 4<<20))
		_ = file.Close()
		if readErr != nil {
			return nil, false, readErr
		}
		if err := DecodeJSON(data, &call); err != nil {
			return nil, false, err
		}
	}
	if call.Observation.Redacted || call.Observation.Capability != observation.Capability || call.Observation.InputDigest != observation.InputDigest {
		return nil, false, errors.New("recorded capability result cannot safely be reused")
	}
	attempts, err := trace.engine.store.Collection(ctx, hookAttempts)
	if err != nil {
		return nil, false, err
	}
	attempt, err := attempts.Get(ctx, trace.invocation+"/"+strconv.FormatInt(trace.attempt, 10))
	if err != nil {
		return nil, false, err
	}
	var value hookAttempt
	if err := DecodeJSON(attempt.Value, &value); err != nil {
		return nil, false, err
	}
	value.ReusedCalls = append(value.ReusedCalls, hookCallReuse{Key: key, Index: observation.Index, SourceAttempt: call.Attempt})
	value.Public = trace.engine.hookAttemptPublic(value, nil)
	attempt.Value, err = json.Marshal(value)
	if err != nil {
		return nil, false, err
	}
	if _, err := attempts.Update(ctx, attempt); err != nil {
		return nil, false, err
	}
	return call.Observation.Result, true, nil
}

func (c *Engine) executeHook(ctx context.Context, col store.Collection, rec store.Record) {
	var in Invocation
	if err := DecodeJSON(rec.Value, &in); err != nil {
		c.hookFailure(ctx, col, rec, in, err)
		return
	}
	if in.Plan != nil {
		c.applyHookPlan(ctx, col, rec, in)
		return
	}
	runtime := c.host.CurrentHooks()
	// A run that follows the live callbacks calls its workflow's current
	// entry, whatever it was queued under (JOB-188).
	in.Entry = LiveEntry(runtime.Config, in)
	program := runtime.Programs[in.Entry]
	if program == nil {
		c.hookFailure(ctx, col, rec, in, errors.New("hook removed from active configuration"))
		return
	}
	pinned := program.digest == in.Digest
	if in.Run != "" {
		pinned = in.RunInput != nil && RunAllowed(runtime.Programs, runtime.Config, in.RunInput.Workflow, in.Digest)
	}
	if !pinned {
		c.hookFailure(ctx, col, rec, in, errors.New("hook manifest changed: restore the pinned configuration before resuming"))
		return
	}
	state, err := c.host.AdmitHook(ctx, runtime, in)
	if err != nil {
		c.hookFailure(ctx, col, rec, in, err)
		return
	}
	if state != "" {
		_, _ = c.saveHook(ctx, col, rec, in, state)
		return
	}
	invokeCtx := context.WithValue(ctx, hookCallContextKey{}, hookCallContext{engine: c, invocation: rec.Key, attempt: rec.Attempts, now: in.AcceptedAt, owner: invocationOwner(in)})
	args := []any{in.RunInput}
	if in.StepInput != nil {
		args = append(args, in.StepInput)
	}
	if in.Event != nil {
		args = []any{in.Event, in.Args}
	}
	result, err := program.engine.Invoke(invokeCtx, program.entry, args...)
	in.Actions, in.Output, in.Decisions = result.Actions, result.Logs, result.Decisions
	in.ResultMetadata, in.ResultOutput = &result.Metadata, result.Output
	in.Public = c.hookInvocationPublic(in)
	if err != nil {
		c.hookFailure(ctx, col, rec, in, err)
		return
	}
	evidence := in.Public
	in, err = c.host.CommitHook(ctx, runtime, rec.Key, in, func(planned Invocation) error {
		planned.Public = c.hookInvocationPublic(planned)
		evidence = planned.Public
		data, err := json.Marshal(planned)
		if err != nil {
			return err
		}
		rec.Value, rec.State = data, "planned"
		rec, err = col.Update(ctx, rec)
		return err
	})
	in.Public = evidence
	if errors.Is(err, domain.ErrConflict) {
		_, _ = c.saveHook(ctx, col, rec, in, "superseded")
		return
	}
	if err != nil {
		c.hookFailure(ctx, col, rec, in, err)
		return
	}
	_, _ = c.saveHook(ctx, col, rec, in, "done")
	c.host.HookApplied(ctx, in)
}

func (c *Engine) applyHookPlan(ctx context.Context, col store.Collection, rec store.Record, in Invocation) {
	err := c.host.ApplyHookPlan(ctx, rec.Key, in)
	if errors.Is(err, domain.ErrConflict) {
		_, _ = c.saveHook(ctx, col, rec, in, "superseded")
		return
	}
	if err != nil {
		c.hookFailure(ctx, col, rec, in, err)
		return
	}
	_, _ = c.saveHook(ctx, col, rec, in, "done")
	c.host.HookApplied(ctx, in)
}

// hookGitHubClient asks the host for the GitHub client on behalf of the
// invocation the call belongs to.
func hookGitHubClient(ctx context.Context, repo string) (*github.Client, error) {
	trace, ok := ctx.Value(hookCallContextKey{}).(hookCallContext)
	if !ok {
		return nil, errors.New("capability call has no durable invocation")
	}
	return trace.engine.host.GitHubClient(ctx, repo)
}

// hookLinearClient is hookGitHubClient for the linear built-in.
func hookLinearClient(ctx context.Context, team string) (*linear.Client, error) {
	trace, ok := ctx.Value(hookCallContextKey{}).(hookCallContext)
	if !ok {
		return nil, errors.New("capability call has no durable invocation")
	}
	return trace.engine.host.LinearClient(ctx, team)
}

// hookResolveAuth resolves an identity-backed HTTP credential for auth= handles.
func hookResolveAuth(ctx context.Context, name string) (automation.Credential, error) {
	trace, ok := ctx.Value(hookCallContextKey{}).(hookCallContext)
	if !ok {
		return automation.Credential{}, errors.New("capability call has no durable invocation")
	}
	return trace.engine.host.ResolveAuth(ctx, name)
}

// hookNow is time.now() in a callback: when the invocation was accepted,
// so a resumed attempt sees the same time and tests follow the controller
// clock.
func hookNow(ctx context.Context) time.Time {
	if trace, ok := ctx.Value(hookCallContextKey{}).(hookCallContext); ok && !trace.now.IsZero() {
		return trace.now
	}
	return time.Now()
}

// hookTickets serves tickets(), runs() and sessions().
func hookTickets(ctx context.Context, q automation.TicketQuery) ([]any, error) {
	trace, ok := ctx.Value(hookCallContextKey{}).(hookCallContext)
	if !ok {
		return nil, errors.New("capability call has no durable invocation")
	}
	return trace.engine.host.ReadTickets(ctx, trace.owner, q)
}

// invocationOwner is the configuration key of a trigger or workflow
// callback, empty for a sync call.
func invocationOwner(in Invocation) string {
	switch {
	case in.Trigger != "":
		return "triggers." + in.Trigger
	case in.RunInput != nil:
		return "workflows." + in.RunInput.Workflow
	}
	return ""
}

// Script step attempts (JOB-124) are journaled like callbacks: one
// invocation record per attempt, and each capability call in hook_calls,
// so automation show lists a step's http, jev and shell calls. Their
// states keep them out of the callback worker (pending, planned) and out
// of Resume (failed, retry).
const (
	StepRunning     = "step_running"
	StepDone        = "step_done"
	StepFailed      = "step_failed"
	StepInterrupted = "step_interrupted"
)

// StepAttempt runs one script step attempt with a journal. key must be
// unique per attempt. An earlier attempt of the same step still marked
// running was cut short by a restart; it is marked interrupted, and its
// calls stay as they were (UNKNOWN when they had started).
func (c *Engine) StepAttempt(ctx context.Context, key string, p *Program, entry string, timeout time.Duration, exec automation.Exec, run *Run, step *Step) (automation.Result, error) {
	col, err := c.store.Collection(ctx, hookInvocations)
	if err != nil {
		return automation.Result{}, err
	}
	c.interruptStepAttempts(ctx, col, run.ID, step.TicketID)
	in := Invocation{AcceptedAt: c.now(), Run: run.ID, Step: step.TicketID, Entry: entry, Digest: p.Digest(), RunInput: run, StepInput: step}
	in.Public = c.hookInvocationPublic(in)
	data, err := json.Marshal(in)
	if err != nil {
		return automation.Result{}, err
	}
	rec, _, err := col.Put(ctx, store.Record{Key: hookKey(key), State: StepRunning, Value: data})
	if err != nil {
		return automation.Result{}, err
	}
	callCtx := context.WithValue(ctx, hookCallContextKey{}, hookCallContext{engine: c, invocation: rec.Key, attempt: rec.Attempts, now: in.AcceptedAt, owner: invocationOwner(in)})
	result, runErr := p.engine.Step(callCtx, entry, timeout, exec, run, step)
	in.Output, in.Decisions = result.Logs, result.Decisions
	in.ResultMetadata, in.ResultOutput = &result.Metadata, result.Output
	state := StepDone
	if runErr != nil {
		state, in.Error = StepFailed, c.hookAuditText(runErr.Error())
	}
	in.Public = c.hookInvocationPublic(in)
	terminal, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if current, err := col.Get(terminal, rec.Key); err == nil {
		_, _ = c.saveHook(terminal, col, current, in, state)
	}
	return result, runErr
}

func (c *Engine) interruptStepAttempts(ctx context.Context, col store.Collection, run, ticket string) {
	records, err := col.List(ctx, store.RecordFilter{Where: map[string]string{"run": run}, States: []string{StepRunning}, Limit: 1000})
	if err != nil {
		return
	}
	for _, rec := range records {
		var in Invocation
		if DecodeJSON(rec.Value, &in) != nil || in.Step != ticket {
			continue
		}
		in.Error = "controller stopped during the attempt"
		in.Public = c.hookPublicError(in.Public, in.Error)
		_, _ = c.saveHook(ctx, col, rec, in, StepInterrupted)
	}
}

// StepAttemptKey is a script step attempt's journal key: the step, its
// claim fence and a start time, since a restart reruns the same fence.
func StepAttemptKey(ticket string, fence int64, start time.Time) string {
	return strings.Join([]string{"step", ticket, strconv.FormatInt(fence, 10), strconv.FormatInt(start.UnixNano(), 10)}, "/")
}
