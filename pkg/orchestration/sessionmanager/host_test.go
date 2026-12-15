package sessionmanager_test

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// nixosProfile is the part of NixOS's generated /etc/profile that reset
// PATH in a resumed session's tool shell (#253).
const nixosProfile = `if [ -z "$__NIXOS_SET_ENVIRONMENT_DONE" ]; then
  export PATH=/run/current-system/sw/bin
fi
`

func specManager(dir, exe string, cfg *config.Config) *sessionmanager.Manager {
	return &sessionmanager.Manager{
		Root:         config.Root{Dir: dir},
		Config:       func() *config.Config { return cfg },
		Log:          testutil.DiscardLog(),
		Options:      sessionmanager.Options{HostExe: exe},
		SocketPath:   func(id string) string { return filepath.Join(dir, "sessions", id, "jobshop.sock") },
		IsolationKey: func(string) []string { return nil },
	}
}

// TestResumeShellEnv (#253): after a resume jcode runs tools as `bash
// -lc`, which reads /etc/profile. The host spec env must survive that
// with the session PATH (jobshop first) and JOBSHOP_* intact.
func TestResumeShellEnv(t *testing.T) {
	t.Parallel()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	dir := t.TempDir()
	exe := filepath.Join(t.TempDir(), "bin", "jobshop")
	cfg := &config.Config{
		Agents: map[string]config.Agent{"fake": {Command: "/bin/false"}},
		Pools:  map[string]config.Pool{"dev": {Agent: "fake", Dir: dir}},
	}
	m := specManager(dir, exe, cfg)
	spec, _, err := m.HostSpec(domain.Ticket{ID: "js-s1", Pool: "dev"}, domain.SessionFields{Agent: "fake"})
	require.NoError(t, err)
	assert.Contains(t, spec.Env, "__NIXOS_SET_ENVIRONMENT_DONE=1")

	profile := filepath.Join(t.TempDir(), "profile")
	testutil.WriteText(t, profile, nixosProfile)
	run := func(script string) string {
		cmd := exec.Command(bash, "--noprofile", "--norc", "-c", script)
		cmd.Env = append([]string{"HOME=" + t.TempDir()}, spec.Env...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		return strings.TrimSpace(string(out))
	}
	got := run(". " + profile + `; echo "$PATH|$JOBSHOP_SESSION"`)
	assert.True(t, strings.HasPrefix(got, filepath.Dir(exe)+":"), "session PATH kept: %s", got)
	assert.True(t, strings.HasSuffix(got, "|js-s1"), got)

	// On a NixOS host, the real login shell too.
	if b, err := os.ReadFile("/etc/profile"); err == nil && strings.Contains(string(b), "__NIXOS_SET_ENVIRONMENT_DONE") {
		cmd := exec.Command(bash, "-lc", `echo "$PATH"`)
		cmd.Env = append([]string{"HOME=" + t.TempDir()}, spec.Env...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		assert.True(t, strings.HasPrefix(strings.TrimSpace(string(out)), filepath.Dir(exe)+":"), string(out))
	}
}

// TestSessionDirArgExpands (#566): ${SESSION_DIR} in a pack's agent args
// loads without an escape and the manager expands it at session start.
func TestSessionDirArgExpands(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	pack := filepath.Join(dir, "pk")
	require.NoError(t, os.MkdirAll(pack, 0o750))
	testutil.WriteText(t, filepath.Join(pack, packpkg.CUEFileName), `packs: pk: {path: ".", prefix: "", vars: {n: 1}
agents: j: {command: "/bin/true", args: ["acp", "--socket", "${SESSION_DIR}/jcode.sock"]}
pools: dev: {agent: "j", dir: "/tmp", prompt: "x 1"}
}`)
	root := config.Root{Dir: dir}
	testutil.WriteText(t, root.Config(), "projects: {js: {}}\npack: "+filepath.Join(pack, packpkg.CUEFileName)+"\n")
	cfg, err := config.Load(root)
	require.NoError(t, err)

	m := specManager(dir, "/bin/jobshop", cfg)
	spec, _, err := m.HostSpec(domain.Ticket{ID: "js-s1", Pool: "dev"}, domain.SessionFields{Agent: "j"})
	require.NoError(t, err)
	assert.Equal(t, []string{"acp", "--socket", filepath.Join(root.SessionDir("js-s1"), "jcode.sock")}, spec.Args)
}

type levelLog struct {
	mu   sync.Mutex
	msgs map[string]slog.Level
}

func (l *levelLog) Enabled(context.Context, slog.Level) bool { return true }
func (l *levelLog) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *levelLog) WithGroup(string) slog.Handler            { return l }

func (l *levelLog) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.msgs[r.Message] = r.Level
	return nil
}

// TestRemoveWorktreeLogLevel: removing a closed session's worktree is
// routine (Info); refusing an open ticket's worktree stays a Warn.
func TestRemoveWorktreeLogLevel(t *testing.T) {
	t.Parallel()
	git := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"}, args...)...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}
	repo := t.TempDir()
	git(repo, "init", "-q")
	git(repo, "commit", "-q", "--allow-empty", "-m", "init")

	root := config.Root{Dir: t.TempDir()}
	cfg := &config.Config{Pools: map[string]config.Pool{"dev": {Repo: repo}}}
	rec := &levelLog{msgs: map[string]slog.Level{}}
	var gitMu sync.Mutex
	m := &sessionmanager.Manager{Root: root, Log: slog.New(rec), GitMu: &gitMu}

	tk := domain.Ticket{ID: "js-s-1", Pool: "dev", Status: domain.StatusOpen}
	work := m.SessionCwdIn(cfg, tk)
	require.NoError(t, os.MkdirAll(filepath.Dir(work), 0o755))
	git(repo, "worktree", "add", "-q", "--detach", work)

	m.RemoveWorktree(cfg, tk, "test")
	assert.Equal(t, slog.LevelWarn, rec.msgs["refusing to remove worktree of live session"])
	assert.NotContains(t, rec.msgs, "removing session worktree")
	assert.DirExists(t, work)

	tk.Status = domain.StatusClosed
	m.RemoveWorktree(cfg, tk, "test")
	assert.Equal(t, slog.LevelInfo, rec.msgs["removing session worktree"])
	assert.NotContains(t, rec.msgs, "git worktree remove", "the remove succeeded")
	assert.NoDirExists(t, work)
}
