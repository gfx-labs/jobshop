package control_test

import (
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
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

func stepFields(t *testing.T, s domain.Ticket) domain.StepFields {
	t.Helper()
	f, err := domain.DecodeFields[domain.StepFields](s)
	require.NoError(t, err)
	return f
}

// claimAs claims ticket id for holder through the admin socket.
func claimAs(t *testing.T, admin *rpc.Client, id, holder string) rpc.ClaimResult {
	t.Helper()
	var cl rpc.ClaimResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{ID: id, Holder: holder}, &cl))
	return cl
}

func ticketOf(t *testing.T, client *rpc.Client, id string) domain.Ticket {
	t.Helper()
	return getTicket(t, client, id).Ticket
}

func appendConfig(t *testing.T, root config.Root, extra string) {
	t.Helper()
	b, err := os.ReadFile(root.Config())
	require.NoError(t, err)
	testutil.WriteFile(t, root.Config(), append(b, extra...), 0o600)
}

func patchFile(t *testing.T, path, old, replacement string) {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(b), old)
	testutil.WriteText(t, path, strings.Replace(string(b), old, replacement, 1))
}
