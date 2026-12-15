package control_test

import (
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// selfPid is skipped by cleanup that signals host pids: an in-process
// host (controltest.InProcHosts) writes the test process's pid.
var selfPid = os.Getpid()

// testLog writes to the test's output, so controller logs show only for
// a failing test or with -v (JOB-49).
func testLog(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(t.Output(), nil))
}

// noRaceExitSleep sets atexit_sleep_ms=0 in GORACE for the processes the
// tests start. The race runtime sleeps 1s at exit by default (to let
// racing goroutines report), and every host, agent and command step a
// test spawns is this test binary, so each child that exits cost a second
// of wall time under -race (JOB-82). Children inherit the env. A value
// already in GORACE is kept. A build without -race ignores GORACE.
func noRaceExitSleep() {
	v := os.Getenv("GORACE")
	if strings.Contains(v, "atexit_sleep_ms") {
		return
	}
	_ = os.Setenv("GORACE", strings.TrimSpace(v+" atexit_sleep_ms=0"))
}

// seedStore opens root's database while no controller runs on it and
// passes it to fn. Tests that need more rows than one page write them
// here in one transaction: one RPC per row cost seconds under -race
// (JOB-117).
func seedStore(t *testing.T, root config.Root, fn func(st store.Store)) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), root.DB(), sqlite.Options{Now: func() time.Time { return controltest.Epoch }})
	require.NoError(t, err)
	fn(st)
	require.NoError(t, st.Close())
}
