// Package stepexec runs the execution half of a controller-run step
// (command, http and script, JOB-157): templating, run dir placement and
// one attempt. It takes a resolved config.Step and a Host for what needs
// the controller (isolated commands, worktrees, slot env) and returns a
// Result. Claims, leases, the step record, escalation and stop-on-shutdown
// stay in pkg/orchestration/control, which this package never imports.
package stepexec

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// ExitNotYet is the command exit code for "not yet, retry after
// retry_after" (EX_TEMPFAIL). It does not count as a failure.
const ExitNotYet = 75

// Step results.
const (
	ResultOK     = "ok"
	ResultNotYet = "not_yet"
	ResultFailed = "failed"
)

// Result is one attempt's outcome.
type Result struct {
	Result     string
	Output     string
	Outcome    string
	Command    string
	RetryAfter time.Duration
	Err        string
	// Structured is a script step's result(output=...).
	Structured map[string]any
}

// failed is a failed Result with err.
func failed(command string, err error) Result {
	return Result{Result: ResultFailed, Command: command, Err: err.Error()}
}

// Cmd is one command an attempt runs.
type Cmd struct {
	Argv []string
	// Pool picks the sandbox, user and cgroup the pool's sessions get;
	// empty runs the command as the controller.
	Pool string
	// Dir is the working dir and Own the run dir bound rw in a sandbox.
	Dir string
	Own string
	// Env is added to the environment (set inside a sandbox).
	Env    []string
	Stdout io.Writer
	Stderr io.Writer
	// Cfg is the config of the pass that started the attempt.
	Cfg *config.Config
}

// Host is what an attempt needs from the controller.
type Host interface {
	// Run runs c, isolated as c.Pool says. A non-zero exit is not an error.
	Run(ctx context.Context, c Cmd) (proc.Exit, error)
	// Worktree makes a locked, detached worktree of repo at ref in dir
	// unless dir exists. what names the owner in errors.
	Worktree(repo, ref, dir, reason, what string) error
	// SlotEnv is the env of the slots t's claim holds.
	SlotEnv(ctx context.Context, t domain.Ticket) []string
	// HostEnv is JOBSHOP_BIN and the PATH that has the controller's binary
	// first, as for sessions (#669). Empty when the binary is unknown.
	HostEnv() []string
}

// Executor runs attempts.
type Executor struct {
	// Root is the controller's root dir: the default working dir and the
	// parent of runs/.
	Root string
	Host Host
	// HTTP is the traced client http steps use.
	HTTP *http.Client
	Now  func() time.Time
}

// Reservations tracks attempts the controller is running, by step ticket id,
// and how many run per workflow step.
type Reservations struct {
	mu      sync.Mutex
	running map[string]bool
	per     map[string]int // workflow/step -> running attempts
}

// Active reports whether a ticket already has a running attempt.
func (a *Reservations) Active(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.running[id]
}

// Reserve claims capacity and returns its release function, or nil if full.
func (a *Reservations) Reserve(t domain.Ticket, s config.Step) func() {
	key := t.Project + "/" + s.ID + "/" + s.Type
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.running[t.ID] || a.per[key] >= s.ConcurrencyLimit() {
		return nil
	}
	if a.running == nil {
		a.running = map[string]bool{}
		a.per = map[string]int{}
	}
	a.running[t.ID] = true
	a.per[key]++
	return func() { a.mu.Lock(); defer a.mu.Unlock(); delete(a.running, t.ID); a.per[key]-- }
}

// Attempt is one attempt of a step.
type Attempt struct {
	Cfg    *config.Config
	Ticket domain.Ticket
	Step   config.Step
	Fields domain.StepFields
	// Key is the attempt key: run/step/fence.
	Key string
	// Store loads the run's vars and earlier steps' outputs.
	Store store.Store
	// Engine and Inputs are for script steps.
	Engine *hooks.Engine
	Inputs func(context.Context) (ScriptInputs, error)
}

// Run runs the attempt under its step timeout and returns the result. It
// does not record it: the caller owns claims, leases and the step record,
// and drops the result when shutdown cut the attempt.
func (e Executor) Run(ctx context.Context, a Attempt) Result {
	tpl, err := LoadTemplates(ctx, a.Store, a.Cfg, a.Fields)
	if err != nil {
		return Result{Result: ResultFailed, Err: err.Error()}
	}
	actx, cancel := context.WithTimeout(ctx, a.Step.Timeout.Or(config.DefaultStepTimeout))
	defer cancel()
	switch a.Step.Type {
	case config.StepCommand:
		return e.command(actx, a.Cfg, a.Ticket, a.Step, a.Fields, tpl, a.Key)
	case config.StepHTTP:
		return e.httpStep(actx, a.Cfg, a.Step, tpl, a.Key)
	case domain.StepScript:
		return e.script(actx, a.Cfg, a.Ticket, a.Step, a.Fields, tpl, a.Key, a.Engine, a.Inputs)
	}
	// Not reachable: autoStepConfig only returns known types. The empty
	// result is recorded as a failure.
	return Result{}
}

// RunDir is a run's scratch dir for its command steps under root: the
// sandbox's own writable dir and the parent of the run worktree (#419).
func RunDir(root, runID string) string {
	return filepath.Join(root, "runs", runID)
}

// Place is where and how a command step runs.
type Place struct {
	Pool string
	Dir  string
	// Own is the run dir when the step is sandboxed or has a worktree.
	Own string
}

// Place resolves a command step's pool and working dir: the run
// worktree when the step asks for one, else the pool's dir, else its
// repo, else the root. It makes the worktree.
func (e Executor) Place(cfg *config.Config, s config.Step, sf domain.StepFields, t Templates) (Place, error) {
	pl := Place{Dir: e.Root}
	if s.Pool == "" {
		return pl, nil
	}
	name, err := cfg.ResolvePool(&t.W, s.Pool, t.Vars)
	if err != nil {
		return pl, err
	}
	pl.Pool = name
	p := cfg.Pools[name]
	switch {
	case p.Dir != "":
		pl.Dir = p.Dir
	case p.Repo != "":
		pl.Dir = p.Repo
	}
	if s.Worktree || cfg.SandboxFor(name).Backend != "" {
		pl.Own = RunDir(e.Root, sf.Run)
		if err := os.MkdirAll(pl.Own, 0o700); err != nil {
			return pl, err
		}
	}
	if s.Worktree {
		if p.Repo == "" {
			return pl, fmt.Errorf("worktree: pool %s has no repo", name)
		}
		pl.Dir = filepath.Join(pl.Own, "work")
		if err := e.Host.Worktree(p.Repo, p.Ref, pl.Dir, "jobshop run "+sf.Run, "pool "+name); err != nil {
			return pl, err
		}
	}
	return pl, nil
}

// RemoveRunDir deletes a run's worktree and scratch dir. gitMu
// serializes git commands on pool repos, as for addWorktree.
func RemoveRunDir(ctx context.Context, log *slog.Logger, gitMu sync.Locker, root, runID string) {
	dir := RunDir(root, runID)
	work := filepath.Join(dir, "work")
	if gd := GitCommonDir(work); gd != "" {
		gitMu.Lock()
		// Locked at add; two --force override the lock.
		if out, err := exec.CommandContext(ctx, "git", "--git-dir", gd, "worktree", "remove", "--force", "--force", work).CombinedOutput(); err != nil {
			log.WarnContext(ctx, "git worktree remove", "run", runID, "err", err, "out", strings.TrimSpace(string(out)))
		}
		gitMu.Unlock()
	}
	if err := os.RemoveAll(dir); err != nil {
		log.WarnContext(ctx, "remove run dir", "run", runID, "err", err)
	}
}

// GitCommonDir is repo's shared git dir, or "" if git does not know it.
func GitCommonDir(repo string) string { return sandbox.GitCommonDir(repo) }

// StaleRunDirs lists the run dirs under root whose run is closed or gone:
// a close that raced a running attempt, or a restart between close and
// removal.
func StaleRunDirs(ctx context.Context, st store.Store, root string) []string {
	ents, err := os.ReadDir(filepath.Join(root, "runs"))
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range ents {
		t, err := st.Get(ctx, e.Name())
		if errors.Is(err, domain.ErrNotFound) || (err == nil && t.Status == domain.StatusClosed) {
			out = append(out, e.Name())
		}
	}
	return out
}
