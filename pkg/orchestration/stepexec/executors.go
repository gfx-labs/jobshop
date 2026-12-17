package stepexec

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	packcue "github.com/gfx-labs/jobshop/pkg/pack/cue"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// withoutPath drops PATH from env: the step's own PATH comes from HostEnv.
func withoutPath(env []string) []string {
	out := env[:0:0]
	for _, kv := range env {
		if !strings.HasPrefix(kv, "PATH=") {
			out = append(out, kv)
		}
	}
	return out
}

// CommandConfig is a callback command step's settings, from the spec its
// fields recorded. ok is false for a workflow command step, whose
// settings are in the workflow.
func CommandConfig(sf domain.StepFields) (config.Step, bool) {
	spec := sf.CommandSpec
	if sf.Type != config.StepCommand || spec == nil {
		return config.Step{}, false
	}
	return config.Step{
		ID: sf.Step, Type: config.StepCommand, Pool: spec.Pool, Run: slices.Clone(spec.Argv),
		Timeout: config.Dur(spec.Timeout), RetryAfter: config.Dur(spec.RetryAfter), OnRestart: spec.OnRestart, Worktree: spec.Worktree,
	}, true
}

// command runs one attempt of a command step.
func (e Executor) command(ctx context.Context, cfg *config.Config, t domain.Ticket, s config.Step, sf domain.StepFields, tpl Templates, attemptKey string) Result {
	argv, err := s.Argv()
	if err != nil {
		return failed("", err)
	}
	// A callback's arguments are values, not Go templates.
	if sf.CommandSpec == nil {
		for i, a := range argv {
			if argv[i], err = tpl.Fill(a); err != nil {
				return failed("", err)
			}
		}
	}
	extra := append(Env(tpl.Vars, attemptKey, t), e.Host.SlotEnv(ctx, t)...)
	// The controller's own binary comes first on PATH and is JOBSHOP_BIN,
	// as for sessions: units run with a PATH that has no jobshop (#669).
	extra = append(extra, e.Host.HostEnv()...)
	env := append(withoutPath(os.Environ()), extra...)
	red := cfg.Redact.Scanner().Redactor(env)
	res := Result{Command: red.Text(strings.Join(argv, " "))}
	if spec := sf.CommandSpec; spec != nil {
		// The pool was checked when the batch was accepted; a reload since
		// may have removed it or moved it to another project.
		if pool, ok := cfg.Pools[spec.Pool]; !ok || pool.Project != t.Project {
			res.Result, res.Err = ResultFailed, fmt.Sprintf("command pool %s is missing or outside step project %s", spec.Pool, t.Project)
			return res
		}
	}
	pl, err := e.Place(cfg, s, sf, tpl)
	if err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		return res
	}
	var out, errOut LimitedBuffer
	cmd := Cmd{Argv: argv, Pool: pl.Pool, Dir: pl.Dir, Own: pl.Own, Env: extra, Stdout: &out, Stderr: &errOut, Cfg: cfg}
	ex, runErr := e.Host.Run(ctx, cmd)
	res.Output = red.Text(out.String())
	res.Outcome = OutcomeOf(res.Output)
	switch {
	case ctx.Err() != nil:
		res.Result, res.Err = ResultFailed, "timed out"
	case runErr == nil && ex.ExitCode == 0 && ex.Signal == "":
		res.Result = ResultOK
	case runErr == nil && ex.Signal == "" && ex.ExitCode == ExitNotYet:
		res.Result = ResultNotYet
	default:
		res.Result = ResultFailed
		if runErr != nil {
			res.Err = runErr.Error()
		} else {
			res.Err = "exit " + ExitText(ex)
		}
		if tail := strings.TrimSpace(red.Text(errOut.String())); tail != "" {
			res.Err += ": " + LastLines(tail, 5)
		}
	}
	return res
}

// ExitText is the exit code, or "signal S", for a command's exit.
func ExitText(ex proc.Exit) string {
	if ex.Signal != "" {
		return "signal " + ex.Signal
	}
	return strconv.Itoa(ex.ExitCode)
}

// StepHTTP builds the traced client shared by step attempts. The ceiling
// bounds calls without a deadline. Each step sets its own shorter timeout.
func StepHTTP() *http.Client { return telemetry.HTTPClient("step", 24*time.Hour) }

// httpStep runs one attempt of an http step.
func (e Executor) httpStep(ctx context.Context, cfg *config.Config, s config.Step, tpl Templates, attemptKey string) Result {
	fill := tpl.Fill
	url, err := fill(s.URL)
	if err != nil {
		return failed("", err)
	}
	res := Result{Command: s.Method + " " + url}
	body, err := fill(s.Body)
	if err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		return res
	}
	req, err := http.NewRequestWithContext(telemetry.WithRoute(ctx, "/step"), s.Method, url, strings.NewReader(body))
	if err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		return res
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range s.Headers {
		if v, err = fill(v); err != nil {
			res.Result, res.Err = ResultFailed, err.Error()
			return res
		}
		req.Header.Set(k, v)
	}
	var secrets []string
	for k, f := range s.HeaderFiles {
		b, err := os.ReadFile(f)
		if err != nil {
			res.Result, res.Err = ResultFailed, fmt.Sprintf("header %s: %v", k, err)
			return res
		}
		v := strings.TrimSpace(string(b))
		req.Header.Set(k, v)
		secrets = append(secrets, "HEADER_SECRET="+v)
	}
	req.Header.Set("Idempotency-Key", attemptKey)
	resp, err := e.HTTP.Do(req)
	if err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		if ctx.Err() != nil {
			res.Err = "timed out"
		}
		return res
	}
	defer func() { _ = resp.Body.Close() }()
	var out LimitedBuffer
	_, _ = io.Copy(&out, resp.Body)
	res.Output = cfg.Redact.Scanner().Redactor(secrets).Text(out.String())
	res.Outcome = OutcomeOf(res.Output)
	switch code := resp.StatusCode; {
	case code >= 200 && code < 300:
		res.Result = ResultOK
	case code == http.StatusConflict || code == http.StatusTooEarly || code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable:
		res.Result = ResultNotYet
		res.RetryAfter = hooks.RetryAfter(resp.Header.Get("Retry-After"), e.Now())
	default:
		res.Result, res.Err = ResultFailed, resp.Status
	}
	return res
}

// Script steps (JOB-124): a Starlark step function the controller runs
// in-process as a durable step, through the same claim, lease, retry and
// restart path as command steps. Only shell leaves the controller, and it
// runs in the step's pool sandbox and worktree.

// ScriptConfig is a script step's static settings, from its fields.
func ScriptConfig(sf domain.StepFields) config.Step {
	s := config.Step{ID: sf.Step, Type: domain.StepScript, Pool: sf.ScriptPool, Worktree: sf.Worktree, Timeout: config.Dur(sf.Timeout), RetryAfter: config.Dur(sf.RetryAfter)}
	// The script owns its retries through start_step; a restart reruns it.
	s.OnRestart = config.OnRestartRetry
	return s
}

// ScriptInputs is what the controller loads for a script attempt: the run
// and step envelopes and the program the run pinned.
type ScriptInputs struct {
	Run     *hooks.Run
	Step    *hooks.Step
	Program *hooks.Program
}

// script runs one attempt of a script step. inputs is called before the
// worktree is made, so a run whose code changed does not leave one.
func (e Executor) script(ctx context.Context, cfg *config.Config, t domain.Ticket, s config.Step, sf domain.StepFields, tpl Templates, attemptKey string, engine *hooks.Engine, inputs func(context.Context) (ScriptInputs, error)) Result {
	res := Result{Command: sf.Script}
	in, err := inputs(ctx)
	if err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		return res
	}
	pl, err := e.Place(cfg, s, sf, tpl)
	if err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		return res
	}
	key := hooks.StepAttemptKey(t.ID, t.Fence, e.Now())
	out, err := engine.StepAttempt(ctx, key, in.Program, sf.Script, s.Timeout.Or(config.DefaultStepTimeout), e.scriptExec(cfg, t, pl, attemptKey), in.Run, in.Step)
	res.Output = out.Logs
	if err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		return res
	}
	if out.Outcome != "" && !config.OutcomePattern.MatchString(out.Outcome) {
		res.Result, res.Err = ResultFailed, fmt.Sprintf("invalid outcome %q", out.Outcome)
		return res
	}
	if len(out.Actions) > 0 {
		res.Result, res.Err = ResultFailed, "a step function returns result(outcome=..., output=...), not actions"
		return res
	}
	if out.NotYet {
		// Not a failure: the controller defers the step by its retry_after.
		res.Result = ResultNotYet
		return res
	}
	if err := packcue.CheckSchema(sf.OutputSchema, out.Output, true); err != nil {
		res.Result, res.Err = ResultFailed, err.Error()
		return res
	}
	res.Result, res.Outcome, res.Structured = ResultOK, out.Outcome, out.Output
	return res
}

// scriptExec runs a step function's shell calls: in the pool's sandbox
// when it has one, with the step worktree (or pool dir) as the default
// cwd, and the same environment as a command step.
func (e Executor) scriptExec(cfg *config.Config, t domain.Ticket, pl Place, attemptKey string) automation.Exec {
	return func(ctx context.Context, req automation.ExecRequest) (int, error) {
		dir := pl.Dir
		if req.Dir != "" {
			dir = req.Dir
			if !filepath.IsAbs(dir) {
				dir = filepath.Join(pl.Dir, dir)
			}
		}
		extra := append([]string{"JOBSHOP_STEP_KEY=" + attemptKey, "JOBSHOP_TICKET=" + t.ID}, e.Host.SlotEnv(ctx, t)...)
		extra = append(extra, e.Host.HostEnv()...)
		for _, k := range slices.Sorted(maps.Keys(req.Env)) {
			extra = append(extra, k+"="+req.Env[k])
		}
		ex, err := e.Host.Run(ctx, Cmd{Argv: req.Argv, Pool: pl.Pool, Dir: dir, Own: pl.Own, Env: extra, Stdout: req.Stdout, Stderr: req.Stderr, Cfg: cfg})
		if err != nil {
			return 0, err
		}
		if ex.Signal != "" {
			return 0, fmt.Errorf("killed by signal %s", ex.Signal)
		}
		return ex.ExitCode, nil
	}
}

// ApplyScript records the structured output of a finished attempt.
func ApplyScript(sf domain.StepFields, res Result) domain.StepFields {
	if sf.Type != domain.StepScript {
		return sf
	}
	sf.StructuredOutput = nil
	if res.Result == ResultOK {
		sf.StructuredOutput = res.Structured
	}
	return sf
}
