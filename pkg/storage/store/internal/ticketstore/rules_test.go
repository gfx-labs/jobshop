package ticketstore

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

var testNow = time.Date(2026, 11, 6, 1, 2, 3, 456789000, time.UTC)

func TestClaimFence(t *testing.T) {
	tk := domain.Ticket{ID: "t1", Status: domain.StatusOpen, Fence: 3}
	c, d, fresh := claimTicket(&tk, "h", time.Minute, testNow)
	assert.True(t, fresh)
	assert.Equal(t, int64(4), c.Fence)
	assert.Equal(t, testNow.Add(time.Minute).Round(0), c.LeaseUntil)
	assert.Equal(t, false, d["resumed"])

	// A resume by the same holder keeps the fence.
	c2, d2, fresh := claimTicket(&tk, "h", time.Minute, testNow)
	assert.False(t, fresh)
	assert.Equal(t, c.Fence, c2.Fence)
	assert.Equal(t, true, d2["resumed"])
	require.NoError(t, holds(tk, c2))
	assert.ErrorIs(t, holds(tk, store.Claim{Holder: "h", Fence: 3}), domain.ErrNotHolder)
}

func TestCanClaim(t *testing.T) {
	open := domain.Ticket{ID: "t", Status: domain.StatusOpen}
	require.NoError(t, canClaim(open, "h", false, false))
	assert.ErrorIs(t, canClaim(open, "h", true, false), domain.ErrNoWork)
	assert.ErrorIs(t, canClaim(open, "h", false, true), domain.ErrNoWork)
	assigned := domain.Ticket{ID: "t", Status: domain.StatusOpen, Holder: "other"}
	assert.ErrorIs(t, canClaim(assigned, "h", false, false), domain.ErrNotHolder)
	held := domain.Ticket{ID: "t", Status: domain.StatusInProgress, Holder: "h"}
	require.NoError(t, canClaim(held, "h", false, true), "a resume does not wait for a slot")
	assert.ErrorIs(t, canClaim(domain.Ticket{Status: domain.StatusClosed}, "h", false, false), domain.ErrClosed)
	assert.ErrorIs(t, stillCandidate(assigned, "h"), domain.ErrConflict)
}

func TestHandoffBumpsFence(t *testing.T) {
	tk := domain.Ticket{ID: "t", Status: domain.StatusInProgress, Holder: "h", Fence: 2, Pool: "a"}
	c := store.Claim{Holder: "h", Fence: 2}
	d, err := handoffRule(&tk, &c, "b", "why")
	require.NoError(t, err)
	assert.Equal(t, domain.StatusOpen, tk.Status)
	assert.Equal(t, int64(3), tk.Fence)
	assert.Equal(t, "b", tk.Pool)
	assert.Equal(t, map[string]any{"from_pool": "a", "pool": "b", "holder": "h", "note": "why"}, d)
	_, err = handoffRule(&tk, nil, "", "")
	assert.ErrorIs(t, err, domain.ErrInvalid)
}

func TestReleaseDeferIsNotFailure(t *testing.T) {
	tk := domain.Ticket{ID: "t", Kind: domain.KindStep, Status: domain.StatusInProgress, Holder: "h", Fence: 1, Fields: json.RawMessage(`{}`)}
	until := testNow.Add(time.Hour)
	d, note, err := releaseRule(&tk, store.Claim{Holder: "h", Fence: 1}, "ci", until, testNow)
	require.NoError(t, err)
	assert.NotContains(t, d, "failures")
	assert.Contains(t, note, "Released until")
	assert.Equal(t, domain.StatusOpen, tk.Status)
}

func TestReleaseDeferRecordsReasonOnStep(t *testing.T) {
	tk := domain.Ticket{ID: "t", Kind: domain.KindStep, Status: domain.StatusInProgress, Holder: "h", Fence: 1, Fields: json.RawMessage(`{"run":"r","step":"implement","retries":3}`)}
	until := testNow.Add(time.Hour)
	_, _, err := releaseRule(&tk, store.Claim{Holder: "h", Fence: 1}, "gather data", until, testNow)
	require.NoError(t, err)
	f, err := domain.DecodeFields[domain.StepFields](tk)
	require.NoError(t, err)
	require.NotNil(t, f.Defer)
	assert.Equal(t, "gather data", f.Defer.Reason)
	assert.True(t, f.Defer.Until.Equal(tk.DeferUntil))
	assert.Equal(t, "implement", f.Step, "other fields are kept")

	task := domain.Ticket{ID: "k", Kind: domain.KindTask, Status: domain.StatusInProgress, Holder: "h", Fence: 1}
	_, _, err = releaseRule(&task, store.Claim{Holder: "h", Fence: 1}, "later", until, testNow)
	require.NoError(t, err)
	assert.Empty(t, task.Fields, "only steps record the reason")
}

func TestCloseRebaseReopensStep(t *testing.T) {
	tk := domain.Ticket{ID: "t", Kind: domain.KindStep, Status: domain.StatusInProgress, Holder: "h"}
	_, note, err := closeRule(&tk, nil, domain.ResolutionRebase, testNow)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusOpen, tk.Status)
	assert.Empty(t, tk.Resolution)
	assert.True(t, tk.ClosedAt.IsZero())
	assert.Contains(t, note, "rebase")
	_, _, err = closeRule(&domain.Ticket{Status: domain.StatusClosed}, nil, "done", testNow)
	assert.ErrorIs(t, err, domain.ErrClosed)
}

func TestExpireUnclaimedIsNotFailure(t *testing.T) {
	tk := domain.Ticket{ID: "t", Kind: domain.KindStep, Status: domain.StatusOpen, Holder: "h"}
	d, note, err := expireRule(&tk, "release", map[string]any{"reason": "gone"}, testNow)
	require.NoError(t, err)
	assert.Empty(t, note)
	assert.Equal(t, "gone", d["reason"])
	assert.Empty(t, tk.Holder)
}

func TestApplyUpdateDiff(t *testing.T) {
	title, same := "new", "p"
	tk := domain.Ticket{ID: "t", Title: "old", Pool: "p", Status: domain.StatusInProgress, Revision: 4}
	d, err := applyUpdate(&tk, store.Update{Title: &title, Pool: &same})
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"title": "new"}, d)
	h := "x"
	_, err = applyUpdate(&tk, store.Update{Holder: &h})
	assert.ErrorIs(t, err, domain.ErrInvalid)
	_, err = applyUpdate(&tk, store.Update{IfRevision: 3})
	assert.ErrorIs(t, err, domain.ErrConflict)

	prev := bump(&tk, testNow)
	assert.Equal(t, int64(4), prev)
	assert.Equal(t, int64(5), tk.Revision)
	assert.Equal(t, testNow.Round(0), tk.UpdatedAt)
}

func TestFieldColumns(t *testing.T) {
	c := fieldColumns(json.RawMessage(`{"key":"k","state":3,"index":2,"wait":{"a":1}}`))
	assert.True(t, c.key.Valid)
	assert.Equal(t, "k", c.key.String)
	assert.False(t, c.state.Valid, "a non-string is NULL")
	assert.False(t, c.to.Valid)
	assert.True(t, c.index.Valid)
	assert.Equal(t, int64(2), c.index.Int64)
	assert.Equal(t, int64(1), c.waiting)
	assert.Equal(t, int64(0), fieldColumns(json.RawMessage(`{"wait":null}`)).waiting)
	assert.Equal(t, fieldCols{}, fieldColumns(json.RawMessage(`bad`)))
}
