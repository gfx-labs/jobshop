// Package testutil provides shared filesystem fixtures for tests.
package testutil

import (
	"io"
	"io/fs"
	"log/slog"
	"os"
	"testing"
)

// DiscardLog returns a silent logger for tests that do not assert log output.
func DiscardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// WriteFile writes a fixture and reports errors at the test call site.
func WriteFile(t testing.TB, path string, data []byte, mode fs.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

// WriteText writes a private text fixture.
func WriteText(t testing.TB, path, text string) {
	t.Helper()
	WriteFile(t, path, []byte(text), 0o600)
}
