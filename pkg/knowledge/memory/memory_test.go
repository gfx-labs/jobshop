package memory_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/knowledge/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func write(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for p, s := range files {
		full := filepath.Join(dir, p)
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
		require.NoError(t, os.WriteFile(full, []byte(s), 0o600))
	}
}

func TestScopes(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"memory/global.md":                 "G",
		"memory/repo/gfx-labs__jobshop.md": "R",
		"memory/repo/other__x.md":          "OTHER",
		"memory/pool/dev.md":               "P",
		"memory/pool/plan.md":              "PLAN",
	})
	files, err := memory.Files(dir, memory.Scope{Repo: "gfx-labs/jobshop", Pool: "dev"}, 0)
	require.NoError(t, err)
	var got []string
	for _, f := range files {
		got = append(got, f.Scope+"="+f.Text)
	}
	assert.Equal(t, []string{"global=G", "repo=R", "pool=P"}, got)

	files, err = memory.Files(dir, memory.Scope{Pool: "nope"}, 0)
	require.NoError(t, err)
	require.Len(t, files, 1, "no repo, unknown pool: global only")

	files, err = memory.Files(dir, memory.Scope{Pool: "../memory/global"}, 0)
	require.NoError(t, err)
	assert.Len(t, files, 1, "a pool name cannot escape the pool dir")
}

func TestCap(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"memory/global.md":   strings.Repeat("é", 30),
		"memory/pool/dev.md": "short",
	})
	out, over, err := memory.Render(dir, memory.Scope{Pool: "dev"}, 10)
	require.NoError(t, err)
	require.Len(t, over, 1)
	assert.Equal(t, 30, over[0].Chars)
	assert.Contains(t, out, "Memory (global, memory/global.md):\n"+strings.Repeat("é", 10)+"\n\n")
	assert.NotContains(t, out, strings.Repeat("é", 11))
	assert.Contains(t, out, "short")

	bad, err := memory.Check(dir, 10)
	require.NoError(t, err)
	require.Len(t, bad, 1)
	assert.Equal(t, filepath.Join("memory", "global.md"), bad[0].Path)
	bad, err = memory.Check(dir, 0)
	require.NoError(t, err)
	assert.Empty(t, bad, "default cap 2200")
}

func TestSkillsIndex(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, map[string]string{
		"skills/zeta/SKILL.md":   "---\nname: zeta-skill\ndescription: \"Do zeta things\"\n---\nbody",
		"skills/alpha/SKILL.md":  "---\nname: alpha\ndescription: Read logs\n---\n",
		"skills/noname/SKILL.md": "no frontmatter",
		"skills/empty/README":    "not a skill",
	})
	out, _, err := memory.Render(dir, memory.Scope{}, 0)
	require.NoError(t, err)
	assert.Equal(t, "Skills (read the file when one applies):\n"+
		"- alpha: Read logs ("+filepath.Join(dir, "skills/alpha/SKILL.md")+")\n"+
		"- noname ("+filepath.Join(dir, "skills/noname/SKILL.md")+")\n"+
		"- zeta-skill: Do zeta things ("+filepath.Join(dir, "skills/zeta/SKILL.md")+")", out)
}

func TestMissingDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "absent")
	out, over, err := memory.Render(dir, memory.Scope{Repo: "a/b", Pool: "dev"}, 0)
	require.NoError(t, err)
	assert.Empty(t, out)
	assert.Empty(t, over)
	bad, err := memory.Check(dir, 0)
	require.NoError(t, err)
	assert.Empty(t, bad)
}

func TestTarget(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"global":                 "memory/global.md",
		"repo/gfx-labs__jobshop": "memory/repo/gfx-labs__jobshop.md",
		"pool/dev.md":            "memory/pool/dev.md",
		"skills/rebase":          "skills/rebase/SKILL.md",
	} {
		got, err := memory.Target(in)
		require.NoError(t, err, in)
		assert.Equal(t, filepath.FromSlash(want), got, in)
	}
	for _, bad := range []string{"", "global/x", "repo/", "repo/a/b", "pool/..", "skills/../x", "x"} {
		_, err := memory.Target(bad)
		assert.Error(t, err, bad)
	}
}

func TestWriteRestore(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rel := filepath.Join("memory", "pool", "dev.md")
	require.NoError(t, memory.Write(dir, rel, "one\n", 0))
	got, ok, err := memory.ReadRaw(dir, rel)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "one\n", got)

	err = memory.Write(dir, rel, strings.Repeat("x", 11), 10)
	require.ErrorIs(t, err, memory.ErrOverCap)
	got, _, _ = memory.ReadRaw(dir, rel)
	assert.Equal(t, "one\n", got, "a refused write leaves the file")

	require.NoError(t, memory.Write(dir, rel, "two\n", 0))
	require.NoError(t, memory.Restore(dir, rel, "one\n", true))
	got, _, _ = memory.ReadRaw(dir, rel)
	assert.Equal(t, "one\n", got)
	require.NoError(t, memory.Restore(dir, rel, "", false))
	_, ok, err = memory.ReadRaw(dir, rel)
	require.NoError(t, err)
	assert.False(t, ok)

	// A skill is not capped; restoring a new skill removes its dir.
	sk := filepath.Join("skills", "s", "SKILL.md")
	require.NoError(t, memory.Write(dir, sk, strings.Repeat("y", 10), 5))
	files, err := memory.List(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.Equal(t, sk, files[0].Path)
	require.NoError(t, memory.Restore(dir, sk, "", false))
	_, err = os.Stat(filepath.Join(dir, "skills", "s"))
	assert.ErrorIs(t, err, os.ErrNotExist)
}
