package config

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SESSION_DIR is expanded by the controller, not the CUE evaluator.
func TestSessionDirArg(t *testing.T) {
	dir := t.TempDir()
	writePack(t, dir, `
agents: j: {command: "jcode", args: ["acp", "--socket", "${SESSION_DIR}/jcode.sock"]}
pools: dev: {agent: "j", repo: "/w", prompt: "x"}
`, "")
	c, err := LoadFile(filepath.Join(dir, FileName))
	require.NoError(t, err)
	assert.Equal(t, []string{"acp", "--socket", "${SESSION_DIR}/jcode.sock"}, c.Agents["j"].Args)
}
