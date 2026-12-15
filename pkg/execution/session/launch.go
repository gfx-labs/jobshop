package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
)

const hostLease = 30 * time.Minute

// Launch describes the paths and configuration that distinguish a host.
type Launch struct {
	ID, HostDir, Socket, Exe, Cwd, TraceParent string
	SandboxKey, IsolationKey                   []string
}

// BuildSpec is used both for a spawn and to check an adopted host's environment.
func BuildSpec(agent config.Agent, l Launch) Spec {
	env := []string{
		"JOBSHOP_SOCKET=" + l.Socket,
		"JOBSHOP_SESSION=" + l.ID,
		"PATH=" + filepath.Dir(l.Exe) + string(os.PathListSeparator) + os.Getenv("PATH"),
		// Agents may run tools in a login shell (jcode does after a resume:
		// `bash -lc`). On NixOS /etc/profile then sources set-environment,
		// which overwrites PATH with the system one, so jobshop and gh
		// vanish (#253). This marker makes it skip that and keep ours.
		"__NIXOS_SET_ENVIRONMENT_DONE=1",
	}
	for k, v := range agent.Env {
		env = append(env, k+"="+v)
	}
	if l.TraceParent != "" {
		// The agent's `jobshop` calls join the session's trace.
		env = append(env, "JOBSHOP_TRACEPARENT="+l.TraceParent)
	}
	// ${SESSION_DIR} lets an agent keep per-session state, e.g.
	// `jcode acp --socket ${SESSION_DIR}/jcode.sock` for a private daemon
	// whose tool shells inherit this env.
	args := make([]string, len(agent.Args))
	for i, a := range agent.Args {
		args[i] = strings.ReplaceAll(a, "${SESSION_DIR}", l.HostDir)
	}
	// The sandbox config is hashed with the env, so a reload that changes
	// it refreshes idle sessions like an env change (#262).
	return Spec{Spec: host.Spec{
		Protocol: host.Protocol, Session: l.ID, Command: agent.Command, Args: args,
		Env: env, EnvHash: envHash(InheritedEnv(), slices.Concat(env, l.SandboxKey, l.IsolationKey)), Dir: l.Cwd,
		LeaseMS: hostLease.Milliseconds(),
	}}
}

// InheritedEnv is the controller env a spawned host starts with.
func InheritedEnv() []string {
	// systemd sets these per service start; hashing them would refresh
	// every session on each controller restart.
	return withoutEnv(os.Environ(), "JOBSHOP_ROOT", "JOBSHOP_SOCKET",
		"INVOCATION_ID", "JOURNAL_STREAM", "SYSTEMD_EXEC_PID", "MEMORY_PRESSURE_WATCH", "MEMORY_PRESSURE_WRITE")
}

// envHash hashes the agent's final env (inherited, overridden by env),
// sorted so agent.Env map order does not matter.
func envHash(inherited, env []string) string {
	m := map[string]string{}
	for _, kv := range slices.Concat(inherited, env) {
		k, v, _ := strings.Cut(kv, "=")
		m[k] = v
	}
	h := sha256.New()
	for _, k := range slices.Sorted(maps.Keys(m)) {
		_, _ = fmt.Fprintf(h, "%s=%s\x00", k, m[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func withoutEnv(env []string, keys ...string) []string {
	out := env[:0:0]
	for _, kv := range env {
		if k, _, ok := strings.Cut(kv, "="); !ok || !slices.Contains(keys, k) {
			out = append(out, kv)
		}
	}
	return out
}

// SetHome puts a mapped home at the path the agent sees.
func (spec *Spec) SetHome(home string) {
	if home != "" {
		// Sandboxed, "~/" binds land at the controller's HOME path, so
		// HOME stays that path; unsandboxed it is the mapped home itself.
		h := home
		if spec.Sandbox != nil {
			h, _ = os.UserHomeDir()
		}
		if h != "" {
			spec.Env = append(spec.Env, "HOME="+h)
		}
	}
}

// Restrict grants the mapped user access to the session and its worktree.
func (spec Spec) Restrict(dir string, u *config.IsolationUser, slot *int) error {
	if u != nil && u.Slots() > 0 {
		if err := sandbox.RestrictSession(spec.User, spec.Dir, *u, slot, dir); err != nil {
			return err
		}
	} else if u := spec.User; u != nil && len(u.Groups) > 0 {
		// The mapped user reaches cli.sock and writes the worktree through
		// the first shared group, so the controller and refinery can still
		// read and remove what it leaves.
		if err := sandbox.ShareDir(dir, u.Groups[0], false); err != nil {
			return host.Permanentf("isolation: share session dir: %w", err)
		}
		if err := sandbox.ShareDir(spec.Dir, u.Groups[0], true); err != nil {
			return host.Permanentf("isolation: share worktree: %w", err)
		}
	}
	return nil
}

// Prepare validates and writes the host spec just before launch.
func (spec Spec) Prepare(dir string, worktree bool, shellProbe []string) error {
	// A worktree was just made; any other cwd must already exist. The
	// host dir check rejects a session whose acp.sock would pass the unix
	// socket path limit before the host starts and fails at bind (acphost#79).
	if err := host.CheckSpawn(spec.Spec, worktree, host.WithHostDir(dir)); err != nil {
		return err
	}
	if err := ProbeShell(spec.Spec, InheritedEnv(), shellProbe); err != nil {
		return err
	}
	if err := Write(dir, spec); err != nil {
		return err
	}
	// The previous host's exit record would make connect() report this
	// host as exited before it has taken the lock.
	_ = os.Remove(filepath.Join(dir, host.ExitFile))
	return nil
}

// Spec is acphost.Spec, stored flat in spec.json.
type Spec struct {
	host.Spec
}

// Write stores s in dir as acphost.SpecFile.
func Write(dir string, s Spec) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, host.SpecFile), b, 0o600)
}

// Read loads the spec from dir. acphost.ReadSpec checks the protocol.
func Read(dir string) (Spec, error) {
	base, err := host.ReadSpec(dir)
	if err != nil {
		return Spec{}, err
	}
	var s Spec
	b, err := os.ReadFile(filepath.Join(dir, host.SpecFile))
	if err != nil {
		return Spec{}, err
	}
	if err := json.Unmarshal(b, &s); err != nil {
		return Spec{}, fmt.Errorf("%s: %w", host.SpecFile, err)
	}
	s.Spec = base
	return s, nil
}

// HostOptions returns the acphost.Main options for the session in dir.
// There are none since conversation export was removed; it stays so
// detached hosts (acphost.MaybeChild in cli.Main, which passes "": its
// options apply to every host) and in-process hosts have one place to
// add them.
func HostOptions(string) []host.Option { return nil }

// Per-session isolation (#540): with isolation.user.per_session each live
// session of a pool runs as its own host uid/gid, map_uid+slot and
// map_gid+slot. The slot is chosen when the session is created (lowest
// free among the pool's open sessions) and kept in the session's fields,
// so a controller restart reuses it and two sessions never share one. A
// full range is a capacity limit: scale up stops at it.
//
// The controller is unprivileged and cannot chown to a subuid, so it
// stays the owner of the session dir and worktree and grants the slot's
// uid, itself and the pool's first group through POSIX ACLs (ApplySlot).
// The agent gets no supplementary groups, so another session's uid
// matches no entry and falls to "other", which has none.

// SlotSource reports which slots the open sessions of a pool hold. The
// controller implements it over the store, where the slot lives in the
// session's durable fields. sessionrt reads nothing else of a session.
type SlotSource interface {
	UsedSlots(ctx context.Context, pool string) (map[int]bool, error)
}

// AllocSlot returns the lowest slot in [0, n) not used by another open
// session of pool, or ok false when all are taken. The caller holds the
// controller's slotMu from this call until the session row carries the
// slot, so two creates cannot pick the same one.
func AllocSlot(ctx context.Context, src SlotSource, pool string, n int) (slot int, ok bool, err error) {
	used, err := src.UsedSlots(ctx, pool)
	if err != nil {
		return 0, false, err
	}
	for s := range n {
		if !used[s] {
			return s, true, nil
		}
	}
	return 0, false, nil
}

// FreeSlots is how many slots in [0, n) pool has left.
func FreeSlots(ctx context.Context, src SlotSource, pool string, n int) (int, error) {
	used, err := src.UsedSlots(ctx, pool)
	if err != nil {
		return 0, err
	}
	free := 0
	for s := range n {
		if !used[s] {
			free++
		}
	}
	return free, nil
}
