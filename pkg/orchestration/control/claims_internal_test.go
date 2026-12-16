package control

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestReleaseGuard (JOB-11): release --until for CI, a PR, a deploy, a
// tag or a merge is refused with the wait add line; --time-wait and a
// reason that is a real timer pass.
func TestReleaseGuard(t *testing.T) {
	t.Parallel()
	clk := newScanClock(time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC))
	c := fixtureController(t, config.Root{Dir: t.TempDir()}, &config.Config{}, clk, nil)
	ctx := t.Context()
	until := clk.Now().Add(30 * time.Minute)

	claimTask := func(title string) scope {
		t.Helper()
		sess := storetest.CreateSession(t, c.store, "dev")
		tk := storetest.CreateTicket(t, c.store, store.NewTicket{Title: title, Pool: "dev"})
		storetest.Claim(t, c.store, tk.ID, sess.ID)
		return scope{actor: sess.ID, session: sess.ID, project: sess.Project, pool: "dev"}
	}

	sc := claimTask("r1")
	for _, reason := range []string{"CI on PR #672", "waiting for checks", "Deploy pending", "tag v1 not pushed", "merge queue"} {
		_, err := c.release(ctx, sc, rpc.ReleaseParams{Reason: reason, Until: &until})
		require.ErrorIs(t, err, domain.ErrInvalid, reason)
		assert.ErrorContains(t, err, "jobshop wait add", reason)
	}
	_, err := c.release(ctx, sc, rpc.ReleaseParams{Reason: "precise: the deploy window opens at 18:00", Until: &until, TimeWait: true})
	require.NoError(t, err)

	sc = claimTask("r2")
	_, err = c.release(ctx, sc, rpc.ReleaseParams{Reason: "rate limit backoff", Until: &until})
	require.NoError(t, err, "not an event")
}
