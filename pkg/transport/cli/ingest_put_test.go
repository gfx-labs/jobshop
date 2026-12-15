package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIngestPut: `ingest put` spools a generic delivery, prints
// duplicate for a repeat id (exit 0 both times), refuses unknown
// endpoints, and fails when the spool cannot be written (#399).
func TestIngestPut(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte(`projects:
  js: {}
ingest:
  endpoints:
    - {name: hints, source: generic, secret_file: s, signature_header: X-Sig, map: {kind: event}}
    - {name: gh, source: github, secret_file: s}
`), 0o600))
	var buf bytes.Buffer
	oldOut, oldIn := stdout, stdin
	stdout = &buf
	t.Cleanup(func() { stdout, stdin = oldOut, oldIn })
	g := &Globals{Root: dir}
	put := func(c ingestPutCmd) error {
		stdin = strings.NewReader(`{"event":"push"}`)
		return c.Run(g)
	}

	require.NoError(t, put(ingestPutCmd{Endpoint: "hints", DeliveryID: "d1"}))
	require.NoError(t, put(ingestPutCmd{Endpoint: "hints", DeliveryID: "d1"}))
	assert.Equal(t, "spooled\nduplicate\n", buf.String())
	require.ErrorContains(t, put(ingestPutCmd{Endpoint: "nope"}), "no endpoint")
	require.ErrorContains(t, put(ingestPutCmd{Endpoint: "gh"}), "generic endpoints")

	// A spool path that is a directory cannot be opened.
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "bad.db"), 0o700))
	require.Error(t, put(ingestPutCmd{Endpoint: "hints", Spool: "bad.db"}))
}

// TestIngestDrainOnce: `ingest drain --once` against a running controller
// exits 0 with an empty spool and reports nothing moved (#335).
func TestIngestDrainOnce(t *testing.T) {
	root := controltest.NewRoot(t, "projects:\n  js: {}\n")
	controltest.StartWith(t, root)

	buf := captureStdout(t)

	require.NoError(t, ingestDrainCmd{Once: true}.Run(&Globals{Socket: root.AdminSocket()}))
	assert.Equal(t, "moved 0 (new 0), bad 0\n", buf.String())
}
