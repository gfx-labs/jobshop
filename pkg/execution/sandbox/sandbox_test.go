package sandbox

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/gfx-labs/acphost/pkg/proc"
	"github.com/gfx-labs/acphost/pkg/sandbox"
	"github.com/gfx-labs/acphost/pkg/userns"
	"github.com/gfx-labs/acphost/pkg/xerr"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestKeepEnv(t *testing.T) {
	keep := []string{"HOME", "JOBSHOP_*"}
	assert.True(t, KeepEnv(keep, "HOME"))
	assert.True(t, KeepEnv(keep, "JOBSHOP_SOCKET"))
	assert.False(t, KeepEnv(keep, "HOMEX"))
	assert.False(t, KeepEnv(keep, "PATH"))
	assert.False(t, KeepEnv(nil, "HOME"))
}

func TestWithin(t *testing.T) {
	assert.True(t, Within("/a/b", "/a/b"))
	assert.True(t, Within("/a/b/c", "/a/b"))
	assert.False(t, Within("/a/bc", "/a/b"))
	assert.False(t, Within("/a", "/a/b"))
}

func TestExpandHome(t *testing.T) {
	h := t.TempDir()
	t.Setenv("HOME", h)
	assert.Equal(t, filepath.Join(h, ".x"), ExpandHome("~/.x"))
	assert.Equal(t, "/etc", ExpandHome("/etc"))
	assert.Equal(t, "~x", ExpandHome("~x"))
}

func TestHasEnv(t *testing.T) {
	assert.True(t, HasEnv([]string{"A=1", "PATH=/bin"}, "PATH"))
	assert.False(t, HasEnv([]string{"PATHX=1"}, "PATH"))
}

// TestOverlayMountsPersist: a persist overlay keeps its upper dir under
// own and recreates an empty work dir; a missing layer is permanent.
func TestOverlayMountsPersist(t *testing.T) {
	own, layer := t.TempDir(), t.TempDir()
	ov := map[string]config.SandboxOverlay{"/opt/x": {Layers: []string{layer}, Mode: config.OverlayPersist}}
	got, err := overlayMounts(ov, own)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, filepath.Join(own, "overlay", "opt_x", "upper"), got[0].Upper)
	assert.DirExists(t, got[0].Work)

	// The work dir must be empty on each spawn.
	require.NoError(t, os.WriteFile(filepath.Join(got[0].Work, "stale"), nil, 0o600))
	_, err = overlayMounts(ov, own)
	require.NoError(t, err)
	assert.NoFileExists(t, filepath.Join(got[0].Work, "stale"))

	require.NoError(t, os.RemoveAll(layer))
	_, err = overlayMounts(ov, own)
	require.ErrorContains(t, err, "missing")
	assert.ErrorAs(t, err, new(*xerr.PermanentError))
}

// TestIsolateSpecNoConfig: a command with a pool and no config is an
// error, not an unisolated run.
func TestIsolateSpecNoConfig(t *testing.T) {
	_, err := IsolateSpec(&proc.Spec{}, CommandSetup{Pool: "p"})
	require.ErrorContains(t, err, "no config")
}

// TestIsolateSpecPlainPool: a pool with no sandbox, user or limits
// leaves the spec alone and asks the controller for nothing.
func TestIsolateSpecPlainPool(t *testing.T) {
	cfg := &config.Config{Pools: map[string]config.Pool{"p": {}}}
	spec := proc.Spec{Command: "true", Dir: "/tmp"}
	cleanup, err := IsolateSpec(&spec, CommandSetup{Cfg: cfg, Pool: "p"})
	require.NoError(t, err)
	assert.Nil(t, cleanup)
	assert.Equal(t, proc.Spec{Command: "true", Dir: "/tmp"}, spec)
}

func TestKeyUnsandboxed(t *testing.T) {
	cfg := &config.Config{Pools: map[string]config.Pool{"p": {}}}
	assert.Nil(t, Key(cfg, "p"))
}

func TestDNSChecksSkipsWithoutCheck(t *testing.T) {
	cfg := &config.Config{Pools: map[string]config.Pool{"p": {}}}
	var d DNSChecks
	require.NoError(t, d.Check(cfg, "p", nil))
	assert.Zero(t, d.Len())
}

// skipNoACL skips where the temp filesystem has no POSIX ACLs, or the
// test runs in a user namespace that does not map the test's uids
// (EINVAL from setxattr).
func skipNoACL(t *testing.T, err error) {
	t.Helper()
	if p := new(xerr.PermanentError); errors.As(err, &p) || errors.Is(err, unix.EINVAL) {
		t.Skip(err)
	}
}

// TestCheckMountsModes: unsandboxed, a 0700 dir above a mount owned by
// someone else is refused with its path and mode, and a granted ACL lets
// the mapped uid through. Sandboxed (acphost#162, JOB-53), only the
// source itself counts, so the same 0700 parent is fine.
func TestCheckMountsModes(t *testing.T) {
	other := os.Getuid() + 100000
	gid := os.Getgid() + 100000
	root := t.TempDir()
	cache := filepath.Join(root, "go")
	require.NoError(t, os.Mkdir(cache, 0o755))
	require.NoError(t, os.Chmod(cache, 0o777))
	require.NoError(t, os.Chmod(root, 0o700))

	sb := &sandbox.Sandbox{RW: []sandbox.Mount{{Src: cache}}}
	err := CheckMounts(nil, cache, other, []int{gid})
	var p *xerr.PermanentError
	require.ErrorAs(t, err, &p)
	// root, or a dir above it closed to others on this host (0700, 0710,
	// 0750 ...), is named with its mode.
	assert.Regexp(t, `cannot use /\S* \(mode 0[0-7][0-7][0246], owner \d+:\d+\)`, err.Error())

	// Sandboxed: the open source (and cwd) under the 0700 root is usable
	// as is; a source closed to the uid is still refused, naming it.
	assert.NoError(t, CheckMounts(sb, cache, other, []int{gid}))
	shut := filepath.Join(root, "shut")
	require.NoError(t, os.Mkdir(shut, 0o700))
	err = CheckMounts(&sandbox.Sandbox{RW: []sandbox.Mount{{Src: shut}}}, cache, other, []int{gid})
	require.ErrorAs(t, err, &p)
	assert.Contains(t, err.Error(), "cannot use "+shut+" (mode 0700")

	// A missing ro mount marked SkipMissing is not checked.
	sb.RO = []sandbox.Mount{{Src: filepath.Join(root, "nope"), SkipMissing: true}}
	assert.NoError(t, CheckMounts(sb, cache, other, []int{gid}))

	skipNoACL(t, GrantSearch(root, other))
	if reachable(filepath.Dir(root), unix.X_OK, other, nil) != nil {
		// Only the leaf checks below hold on this host.
		require.NoError(t, RestrictDir(cache, other, gid, false))
		assert.NoError(t, Allowed(root, unix.X_OK, other, nil))
		assert.NoError(t, Allowed(cache, unix.R_OK|unix.W_OK|unix.X_OK, other, nil))
		t.Skip("a dir above the temp dir is closed to others here")
	}
	require.NoError(t, RestrictDir(cache, other, gid, false))
	assert.NoError(t, CheckMounts(nil, cache, other, []int{gid}))
}

// TestGrantSearchKeepsEntries adds x for a uid without dropping the
// owner's bits or an earlier named entry.
func TestGrantSearchKeepsEntries(t *testing.T) {
	d := t.TempDir()
	require.NoError(t, os.Chmod(d, 0o700))
	skipNoACL(t, GrantSearch(d, 4242))
	require.NoError(t, GrantSearch(d, 4343))
	require.NoError(t, GrantSearch(d, 4343), "idempotent")
	for _, uid := range []int{4242, 4343} {
		assert.NoError(t, Allowed(d, unix.X_OK, uid, nil))
		assert.Error(t, Allowed(d, unix.R_OK, uid, nil), "search only")
	}
	assert.NoError(t, Allowed(d, unix.R_OK|unix.W_OK|unix.X_OK, os.Getuid(), nil), "owner keeps rwx")
	assert.Error(t, Allowed(d, unix.X_OK, 4444, nil), "others still out")
}

func TestApplySlot(t *testing.T) {
	u := config.IsolationUser{UID: 1000, MapUID: 100000, MapGID: 200000, Groups: []string{"100"}, PerSession: &config.PerSession{Range: 4}}
	for slot, wantCount := range []int{4, 3, 2, 1} {
		user := &userns.User{UID: 1000, GID: 1000, MapUID: 100000, MapGID: 200000, Groups: []int{100}}
		require.NoError(t, ApplySlot(user, u, &slot))
		assert.Equal(t, 100000+slot, user.MapUID)
		assert.Equal(t, 200000+slot, user.MapGID)
		assert.Equal(t, wantCount, user.MapCount, "slot %d reserves to end of block", slot)
		assert.Empty(t, user.Groups, "no shared groups across sessions")
	}

	user := &userns.User{UID: 1000, GID: 1000, MapUID: 100000, MapGID: 200000}
	var p *xerr.PermanentError
	assert.ErrorAs(t, ApplySlot(user, u, nil), &p, "no slot is permanent")
	big := 4
	assert.ErrorAs(t, ApplySlot(user, u, &big), &p, "slot outside a shrunk range")
}

func TestSessionACL(t *testing.T) {
	b := sessionACL(100003, 100, false)
	require.Len(t, b, 4+6*8)
	assert.Equal(t, uint32(aclVersion), binary.LittleEndian.Uint32(b))
	var tags []uint16
	for i := 4; i < len(b); i += 8 {
		tags = append(tags, binary.LittleEndian.Uint16(b[i:]))
	}
	assert.Equal(t, []uint16{aclUserObj, aclUser, aclGroupObj, aclGroup, aclMask, aclOther}, tags)
	assert.Equal(t, uint32(100003), binary.LittleEndian.Uint32(b[4+8+4:]))
	assert.Equal(t, uint16(0), binary.LittleEndian.Uint16(b[4+5*8+2:]), "other gets nothing")
}

// TestRestrictDir writes the ACLs on a real directory tree and checks
// the kernel accepts them; skipped where the filesystem has no ACLs.
func TestRestrictDir(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "a"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a", "f"), []byte("x"), 0o644))
	err := RestrictDir(dir, os.Getuid()+1, os.Getgid(), true)
	if p := new(xerr.PermanentError); errors.As(err, &p) {
		t.Skip(err)
	}
	// JOB-18: inside a user namespace that maps only the caller (agent
	// sandboxes), the kernel rejects an ACL naming an unmapped uid with
	// EINVAL. The controller runs unnamespaced, so only the test skips.
	if errors.Is(err, unix.EINVAL) {
		t.Skipf("uid %d is not mapped in this user namespace: %v", os.Getuid()+1, err)
	}
	require.NoError(t, err)
	buf := make([]byte, 256)
	n, err := unix.Lgetxattr(filepath.Join(dir, "a", "f"), aclAccessKey, buf)
	require.NoError(t, err)
	assert.Equal(t, sessionACL(os.Getuid()+1, os.Getgid(), true), buf[:n])
	n, err = unix.Lgetxattr(filepath.Join(dir, "a"), aclDefault, buf)
	require.NoError(t, err)
	assert.Equal(t, sessionACL(os.Getuid()+1, os.Getgid(), false), buf[:n])
	st, err := os.Stat(filepath.Join(dir, "a", "f"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), st.Mode().Perm()&0o607, "group shows the mask, other none")
}
