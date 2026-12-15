package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/goccy/go-yaml"
	"github.com/stretchr/testify/require"
)

func TestConfigResolveCUE(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
		return path
	}
	write("pack.cue", `package work
projects: js: {}
agents: a: command: "echo"
pools: dev: {agent: "a", dir: "/tmp", max_sessions: 2}
`)
	service := write("jobshop.yaml", "pack: pack.cue\n")
	old := stdout
	t.Cleanup(func() { stdout = old })
	resolve := func(file, format string) map[string]any {
		var output bytes.Buffer
		stdout = &output
		require.Equal(t, 0, Main([]string{"config", "resolve", "--file", file, "--format", format}, nil))
		var result map[string]any
		if format == "json" {
			require.NoError(t, json.Unmarshal(output.Bytes(), &result))
		} else {
			// Normalize numeric types through JSON for a format-independent comparison.
			var parsed map[string]any
			require.NoError(t, yaml.Unmarshal(output.Bytes(), &parsed))
			b, err := json.Marshal(parsed)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(b, &result))
		}
		require.NotContains(t, result, "pack")
		require.NotContains(t, result, "packs")
		return result
	}
	before := resolve(service, "json")
	require.Equal(t, before, resolve(service, "yaml"))
	pools, ok := before["pools"].(map[string]any)
	require.True(t, ok)
	dev, ok := pools["dev"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, float64(2), dev["max_sessions"])
	write("pack.cue", `package work
projects: js: {}
agents: a: command: "echo"
pools: dev: {agent: "a", dir: "/tmp", max_sessions: 3}
`)
	require.NotEqual(t, before, resolve(service, "json"), "resolution must read the current CUE pack")
}
