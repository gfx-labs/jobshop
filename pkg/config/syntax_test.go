package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// SESSION_DIR is expanded by the controller, not the CUE evaluator.
func TestSessionDirArg(t *testing.T) {
	c := mustLoadPack(t, t.TempDir(), `
agents: j: {command: "jcode", args: ["acp", "--socket", "${SESSION_DIR}/jcode.sock"]}
pools: dev: {agent: "j", repo: "/w", prompt: "x"}
`, "")
	assert.Equal(t, []string{"acp", "--socket", "${SESSION_DIR}/jcode.sock"}, c.Agents["j"].Args)
}
