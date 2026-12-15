package hooksvc

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Command is a command the controller runs for a hook, prompt rule,
// Desk exec, trigger check or command step (#810). Pool picks the
// sandbox, mapped user and cgroup limits sessions of that pool get;
// empty runs it unisolated (still its own process group, killed with
// ctx and with the controller).
type Command struct {
	Argv []string
	Pool string
	// Dir is the working dir. With a sandbox it must be inside Own or be
	// bound rw by the pool; empty with a sandbox is a fresh scratch dir.
	Dir string
	// Own is bound rw in the sandbox (a run dir). Empty: a scratch dir
	// under the root, removed after.
	Own    string
	Env    []string // added to the environment (set inside a sandbox)
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Name   string // cgroup name prefix
	// Cfg is the config the pool's isolation comes from, required with
	// Pool: the pass's in pass code (JOB-104), else the live config.
	Cfg *config.Config
}

// RunIsolated runs ic and returns its exit. err is a start failure, a
// setup failure (wrapping sandbox.ErrSetup) or a wait error; a non-zero exit is
// not an error.
func (s *Service) RunIsolated(ctx context.Context, ic Command) (proc.Exit, error) {
	// One exec span per command: the program, what it is for (ic.Name) and
	// the exit, never the script, env or stdin (JOB-105).
	ctx, done := telemetry.StartExec(ctx, ic.Argv[0], ic.Name)
	ex, err := s.runIsolatedCmd(ctx, ic)
	code := ex.ExitCode
	if err != nil {
		code = -1
	}
	done(code, err)
	return ex, err
}

func (s *Service) runIsolatedCmd(ctx context.Context, ic Command) (proc.Exit, error) {
	spec := proc.Spec{Command: ic.Argv[0], Args: ic.Argv[1:], Dir: ic.Dir, Env: ic.Env}
	if ic.Pool != "" {
		cleanup, err := sandbox.IsolateSpec(&spec, sandbox.CommandSetup{
			Cfg: ic.Cfg, Pool: ic.Pool, Own: ic.Own, Name: ic.Name,
			TmpDir: filepath.Join(s.deps.Dir, "tmp"),
			Exe:    s.deps.Exe,
			Cgroup: s.deps.Cgroup,
		})
		if cleanup != nil {
			defer cleanup()
		}
		if err != nil {
			return proc.Exit{}, fmt.Errorf("%w: %w", sandbox.ErrSetup, err)
		}
	}
	return sandbox.Run(ctx, spec, sandbox.Streams{Stdin: ic.Stdin, Stdout: ic.Stdout, Stderr: ic.Stderr})
}

// ShArgv is sh -c command.
func ShArgv(command string) []string { return []string{"sh", "-c", command} }

// Isolates reports whether pool has a sandbox, mapped user or cgroup
// limits for RunIsolated to apply. A pool with none runs commands as
// before, in the root dir.
func Isolates(cfg *config.Config, pool string) bool {
	if pool == "" {
		return false
	}
	iso := cfg.IsolationFor(pool)
	return cfg.SandboxFor(pool).Backend != "" || iso.User != nil || iso.Limits != nil
}

// ExitText is "code N" or "signal S" for a command's exit.
func ExitText(ex proc.Exit) string {
	if ex.Signal != "" {
		return "signal " + ex.Signal
	}
	return fmt.Sprintf("%d", ex.ExitCode)
}

// hookCommands keeps sandbox and process-group mechanics behind the hook executor.
type hookCommands struct {
	s   *Service
	cfg *config.Config
}

func (h hookCommands) ExecuteHook(ctx context.Context, command, pool string, body []byte) (hooks.CommandResult, error) {
	var stdout bytes.Buffer
	var stderr strings.Builder
	ic := Command{Argv: ShArgv(command), Pool: pool, Stdin: bytes.NewReader(body), Name: "hook", Cfg: h.cfg, Stdout: &stdout, Stderr: &stderr}
	if !Isolates(h.cfg, pool) {
		ic.Pool, ic.Dir = "", h.s.deps.Dir
	}
	ex, err := h.s.RunIsolated(ctx, ic)
	return hooks.CommandResult{Output: stdout.Bytes(), Stderr: stderr.String(), ExitCode: ex.ExitCode, Signal: ex.Signal}, err
}
