package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// desk_commands merge per name from packs; with a prefix the names are
// prefixed like pools (#542).
func TestDeskCommandsFromPack(t *testing.T) {
	c := mustLoadPack(t, t.TempDir(), `
#Pack: {path: ".", prefix?: string, desk_commands: report: {command: "./report.sh", timeout: "5s"}}
packs: a: #Pack & {prefix: ""}
packs: b: #Pack
`, "desk_commands:\n  report:\n    timeout: 10s\n")
	assert.Equal(t, DeskCommand{Command: "./report.sh", Timeout: "10s"}, c.DeskCommands["report"], "host overrides one field")
	assert.Equal(t, DeskCommand{Command: "./report.sh", Timeout: "5s"}, c.DeskCommands["b-report"])
}

func TestDeskCommandsInvalid(t *testing.T) {
	for _, bad := range []string{
		"desk_commands: {x: {}}",
		"desk_commands: {x: {command: a, timeout: soon}}",
		"desk_commands: {Bad: {command: a}}",
	} {
		_, err := Parse([]byte(hostBase + bad))
		assert.Error(t, err, bad)
	}
}
