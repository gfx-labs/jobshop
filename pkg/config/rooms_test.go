package config_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
)

func TestParseRoomsConfig(t *testing.T) {
	yaml := `
default_project: js
projects:
  js: {prefix: js}
agents:
  codex: {command: echo}
pools:
  chat: {project: js, agent: codex, type: chat, dir: .}
rooms:
  ops:
    pool: chat
    name: Ops Room
    reply_mode: mention
    prompt: "Triage alerts."
    bindings:
      - gateway: discord
        channel: "111"
        label: "#ops"
        direction: bidirectional
        relay_humans: true
      - gateway: slack
        channel: "C222"
        label: "#ops-slack"
        direction: outbound
        relay_humans: false
`
	c, err := config.Parse([]byte(yaml))
	require.NoError(t, err)
	ops := c.Rooms["ops"]
	assert.Equal(t, "Ops Room", ops.EffectiveName("ops"))
	assert.Equal(t, "room:ops", ops.EffectiveKey("ops"))
	require.Len(t, ops.Bindings, 2)
	assert.Equal(t, "discord", ops.Bindings[0].Gateway)
	assert.Equal(t, "outbound", ops.Bindings[1].Direction)
	require.NotNil(t, ops.Bindings[1].RelayHumans)
	assert.False(t, *ops.Bindings[1].RelayHumans)
}

func TestParseRoomsValidationErrors(t *testing.T) {
	base := `
default_project: js
projects:
  js: {prefix: js}
agents:
  codex: {command: echo}
pools:
  chat: {project: js, agent: codex, type: chat, dir: .}
  work: {project: js, agent: codex, dir: .}
`
	cases := []struct {
		name  string
		extra string
		want  string
	}{
		{
			name:  "non-chat pool",
			extra: "rooms:\n  ops: {pool: work}\n",
			want:  "must be a configured chat pool",
		},
		{
			name:  "invalid direction",
			extra: "rooms:\n  ops:\n    pool: chat\n    bindings: [{gateway: discord, channel: '1', direction: sideways}]\n",
			want:  "binding direction",
		},
		{
			name: "duplicate binding across rooms",
			extra: `rooms:
  a:
    pool: chat
    bindings: [{gateway: discord, channel: "111"}]
  b:
    pool: chat
    bindings: [{gateway: discord, channel: "111"}]
`,
			want: "already bound to rooms.a",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.Parse([]byte(base + tc.extra))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
