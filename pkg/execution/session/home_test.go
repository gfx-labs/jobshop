package session

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/xerr"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// skipNoACL skips where the temp filesystem has no POSIX ACLs, or the
// test runs in a user namespace that does not map the test's uids
// (EINVAL from setxattr).
func skipNoACL(t *testing.T, err error) {
	t.Helper()
	if p := new(xerr.PermanentError); errors.As(err, &p) || errors.Is(err, unix.EINVAL) {
		t.Skip(err)
	}
}

// TestPrepareHome copies a login file into the home and grants the tree
// to the mapped uid; a missing file is skipped.
func TestPrepareHome(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	require.NoError(t, os.MkdirAll(filepath.Join(os.Getenv("HOME"), ".jcode"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("HOME"), ".jcode", "auth.json"), []byte(`{"k":1}`), 0o600))
	h := Homes{Root: t.TempDir(), Log: slog.New(slog.DiscardHandler)}
	home := h.Dir("dev", nil, nil)
	assert.Equal(t, filepath.Join(h.Root, "homes", "dev"), home)
	uid, gid := os.Getuid()+100000, os.Getgid()
	err := h.Prepare(home, uid, []int{gid}, []string{"~/.jcode/auth.json", "~/.missing"})
	skipNoACL(t, err)
	require.NoError(t, err)
	b, err := os.ReadFile(filepath.Join(home, ".jcode", "auth.json"))
	require.NoError(t, err)
	assert.JSONEq(t, `{"k":1}`, string(b))
	assert.NoError(t, sandbox.Allowed(filepath.Join(home, ".jcode", "auth.json"), unix.R_OK, uid, nil))
	assert.NoError(t, sandbox.Allowed(filepath.Join(home, ".jcode"), unix.R_OK|unix.W_OK|unix.X_OK, uid, nil))
}

// TestHomeDirSlot: per_session ids give each slot its own home, a pool
// without them one shared home.
func TestHomeDirSlot(t *testing.T) {
	h := Homes{Root: "/r"}
	per := &config.IsolationUser{PerSession: &config.PerSession{Range: 2}}
	assert.Equal(t, "/r/homes/dev-1", h.Dir("dev", per, new(1)))
	assert.Equal(t, "/r/homes/dev", h.Dir("dev", per, nil))
	assert.Equal(t, "/r/homes/dev", h.Dir("dev", &config.IsolationUser{}, new(1)))
}

// TestMappedUser: slots offset the ids and drop supplementary groups;
// no user means not mapped.
func TestMappedUser(t *testing.T) {
	_, _, ok, err := MappedUser(nil, nil)
	require.NoError(t, err)
	assert.False(t, ok)

	u := &config.IsolationUser{MapUID: 100000, MapGID: 200000, Groups: []string{"nosuchgroup-js153"}, PerSession: &config.PerSession{Range: 4}}
	uid, gids, ok, err := MappedUser(u, new(3))
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, 100003, uid)
	assert.Equal(t, []int{200003}, gids)

	u.PerSession = nil
	_, _, _, err = MappedUser(u, nil)
	require.Error(t, err, "an unknown shared group is a permanent error")
}

// TestRemoveSlot deletes the home unless a host still runs in the
// session dir.
func TestRemoveSlot(t *testing.T) {
	h := Homes{Root: t.TempDir(), Log: slog.New(slog.DiscardHandler)}
	home := filepath.Join(h.Root, "homes", "dev-0")
	require.NoError(t, os.MkdirAll(filepath.Join(home, ".cache"), 0o700))
	h.RemoveSlot("s1", filepath.Join(h.Root, "sessions", "s1"), home)
	assert.NoDirExists(t, home)
}

// oldSpec is a spec.json from a controller that still set conv_export.
const oldSpec = `{
  "protocol": 1,
  "session": "js-1",
  "command": "agent",
  "args": ["acp"],
  "env": ["A=1"],
  "env_hash": "h",
  "dir": "/work",
  "lease_ms": 60000,
  "conv_export": {
    "logs_url": "http://otel/v1/logs",
    "pool": "dev",
    "project": "js"
  }
}`

// TestReadOldFormat: conv_export (removed by #530) is ignored and the
// host gets no exporter.
func TestReadOldFormat(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, acphost.SpecFile), []byte(oldSpec), 0o600))

	s, err := Read(dir)
	require.NoError(t, err)
	assert.Equal(t, "js-1", s.Session)
	assert.Equal(t, []string{"acp"}, s.Args)
	assert.Equal(t, "h", s.EnvHash)

	base, err := acphost.ReadSpec(dir)
	require.NoError(t, err)
	assert.Equal(t, s.Spec, base)

	require.NoError(t, Write(dir, s))
	b, err := os.ReadFile(filepath.Join(dir, acphost.SpecFile))
	require.NoError(t, err)
	assert.NotContains(t, string(b), "conv_export")
}

// failingGit puts a git on PATH that does the real `worktree add` without
// a checkout, writes a file into the new directory and then fails with
// hundreds of "error: unable to write file" lines, like a full disk.
func failingGit(t *testing.T) {
	t.Helper()
	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	bin := t.TempDir()
	script := `#!/bin/sh
if [ "$3" = worktree ] && [ "$4" = add ]; then
  for last; do :; done
  dir=$(eval echo \${$(($# - 1))})
  "` + realGit + `" "$@" --no-checkout >/dev/null 2>&1 || exit $?
  echo partial > "$dir/partial.txt"
  i=0
  while [ $i -lt 400 ]; do
    echo "error: unable to write file $dir/f$i"
    i=$((i + 1))
  done
  echo "fatal: unable to checkout working tree"
  exit 128
fi
exec "` + realGit + `" "$@"
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func gitInit(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	for _, args := range [][]string{
		{"init", "-q"},
		{"-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "x"},
	} {
		out, err := exec.Command("git", append([]string{"-C", repo}, args...)...).CombinedOutput()
		require.NoError(t, err, string(out))
	}
	return repo
}

// TestAddWorktreeBoundsErrorAndCleans: a checkout that fails on every file
// gives a short error that starts with the first line, and leaves neither
// the directory nor the worktree entry behind.
func TestAddWorktreeBoundsErrorAndCleans(t *testing.T) {
	repo := gitInit(t)
	failingGit(t)
	cwd := filepath.Join(t.TempDir(), "wt")

	err := AddWorktree(slog.New(slog.DiscardHandler), repo, "", cwd, "test", "test")
	require.Error(t, err)
	msg := err.Error()
	assert.Less(t, len(msg), 2048)
	assert.Contains(t, msg, "error: unable to write file "+cwd+"/f0\n")
	assert.Contains(t, msg, "... and 396 more lines")
	assert.NotContains(t, msg, "/f399")
	// A write failure stays retryable.
	assert.False(t, errors.As(err, new(*xerr.PermanentError)))

	_, statErr := os.Stat(cwd)
	assert.ErrorIs(t, statErr, fs.ErrNotExist)
	list, err := exec.Command("git", "-C", repo, "worktree", "list", "--porcelain").CombinedOutput()
	require.NoError(t, err)
	assert.NotContains(t, string(list), cwd)
}

func TestBoundOutput(t *testing.T) {
	assert.Equal(t, "a\nb", boundOutput(" a\nb\n"))
	long := strings.Repeat("x", 5000)
	assert.Less(t, len(boundOutput(long)), maxOutputBytes+10)
}

func TestWorktreeAddPermanent(t *testing.T) {
	for _, s := range []string{"fatal: not a git repository", "fatal: invalid reference: x", "fatal: not a valid object name", "error: Permission denied", "No such file or directory"} {
		assert.True(t, worktreeAddPermanent(s), s)
	}
	assert.False(t, worktreeAddPermanent("error: unable to write file x\nfatal: unable to checkout working tree"))
	assert.False(t, worktreeAddPermanent("fatal: '/x' is a missing but locked worktree"))
}
