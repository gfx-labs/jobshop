package controlapi_test

import (
	"context"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/controlapi"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReleaseGuard (JOB-11): release --until for CI, a PR, a deploy, a
// tag or a merge is refused with the wait add line; --time-wait and a
// reason that is a real timer pass.
func TestReleaseGuard(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	cfg := &config.Config{}
	svc := &controlapi.Service{
		Host: &controlapi.Host{
			Config: func() *config.Config { return cfg },
			TicketHost: controlapi.TicketHost{
				AssignDeferred: func(context.Context, domain.Ticket, string) {},
				StepEvent:      func(context.Context, *config.Config, domain.Ticket) {},
			},
		},
		Pass: controlapi.Pass{Now: clk.Now, Store: st, Log: testutil.DiscardLog()},
	}
	ctx := t.Context()
	until := clk.Now().Add(30 * time.Minute)

	claimTask := func(title string) rpc.Whoami {
		t.Helper()
		sess := storetest.CreateSession(t, st, "dev")
		tk := storetest.CreateTicket(t, st, store.NewTicket{Title: title, Pool: "dev"})
		storetest.Claim(t, st, tk.ID, sess.ID)
		return rpc.Whoami{Actor: sess.ID, Session: sess.ID, Project: sess.Project, Pool: "dev"}
	}

	sc := claimTask("r1")
	for _, reason := range []string{"CI on PR #672", "waiting for checks", "Deploy pending", "tag v1 not pushed", "merge queue"} {
		_, err := svc.Release(ctx, sc, rpc.ReleaseParams{Reason: reason, Until: &until})
		require.ErrorIs(t, err, domain.ErrInvalid, reason)
		assert.ErrorContains(t, err, "jobshop wait add", reason)
	}
	_, err := svc.Release(ctx, sc, rpc.ReleaseParams{Reason: "precise: the deploy window opens at 18:00", Until: &until, TimeWait: true})
	require.NoError(t, err)

	sc = claimTask("r2")
	_, err = svc.Release(ctx, sc, rpc.ReleaseParams{Reason: "rate limit backoff", Until: &until})
	require.NoError(t, err, "not an event")
}
