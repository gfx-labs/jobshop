package tracker_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type triggerHost struct {
	triggers.Host
	cfg *config.Config
	st  store.Store
	now func() time.Time
	log *slog.Logger
}

func (h triggerHost) Config() *config.Config { return h.cfg }
func (h triggerHost) Store() store.Store     { return h.st }
func (h triggerHost) Now() time.Time         { return h.now() }
func (h triggerHost) Log() *slog.Logger      { return h.log }

func TestLinearIntakeRPC(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	cfg := &config.Config{
		Triggers: map[string]config.Trigger{
			"scan": {When: config.TriggerWhen{Scan: []config.ScanSignal{
				{Signal: config.SignalLinearIssueNoRun, Team: "ENG", States: "Todo, Backlog"},
			}}},
		},
	}
	svc := tracker.New(tracker.Dependencies{
		Root: config.Root{Dir: dir},
		Host: triggerHost{cfg: cfg, st: st, now: clk.Now, log: testutil.DiscardLog()},
	})

	res, err := svc.LinearIntake(rpc.LinearIntakeParams{Team: "eng"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true, States: []string{"Todo", "Backlog"}}, res)

	res, err = svc.LinearIntake(rpc.LinearIntakeParams{Team: "OPS"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{}, res)

	_, err = svc.LinearIntake(rpc.LinearIntakeParams{})
	require.ErrorIs(t, err, domain.ErrInvalid)

	cfg.Triggers["scan"] = config.Trigger{When: config.TriggerWhen{Scan: []config.ScanSignal{
		{Signal: config.SignalLinearIssueNoRun, Team: "ENG"},
	}}}
	res, err = svc.LinearIntake(rpc.LinearIntakeParams{Team: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true}, res)
}
