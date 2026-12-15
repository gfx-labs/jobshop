package control_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stepByName maps workflow step ids to their tickets in r.
func stepByName(t *testing.T, r rpc.RunResult) map[string]domain.Ticket {
	t.Helper()
	out := map[string]domain.Ticket{}
	for _, s := range r.Steps {
		f, err := domain.DecodeFields[domain.StepFields](s)
		require.NoError(t, err)
		out[f.Step] = s
	}
	return out
}

func closeOutcome(t *testing.T, admin *rpc.Client, id, outcome string) {
	t.Helper()
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: id, Outcome: outcome}, nil))
}

// TestRunGraphApprove: review and device become ready together after
// build (needs:), the approve outcome opens rollout and accept, and the
// run closes done.
func TestRunGraphApprove(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "graph", Vars: map[string]string{"issue": "7"}})
	s := stepByName(t, r)
	assert.Equal(t, []string{s["build"].ID}, readyIDs(t, admin), "only build is ready")

	closeStep(t, admin, s["build"].ID, "done")
	assert.ElementsMatch(t, []string{s["review"].ID, s["device"].ID}, readyIDs(t, admin), "parallel steps ready together")

	closeOutcome(t, admin, s["review"].ID, "approve")
	assert.Equal(t, []string{s["device"].ID}, readyIDs(t, admin), "rollout still waits on device")
	closeStep(t, admin, s["device"].ID, "done")
	assert.Equal(t, []string{s["rollout"].ID}, readyIDs(t, admin), "approve opens rollout")

	closeStep(t, admin, s["rollout"].ID, "done")
	assert.Equal(t, []string{s["accept"].ID}, readyIDs(t, admin))
	closeStep(t, admin, s["accept"].ID, "done")

	got := showRun(t, admin, r.Run.ID)
	assert.Equal(t, domain.RunDone, runState(t, got))
	rf, err := domain.DecodeFields[domain.StepFields](stepByName(t, got)["review"])
	require.NoError(t, err)
	assert.Equal(t, "approve", rf.Outcome)
}

// TestRunGraphReject: a reject outcome skips both gated steps (the second
// only after the first is skipped) and the run closes done.
func TestRunGraphReject(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "graph", Vars: map[string]string{"issue": "8"}})
	s := stepByName(t, r)
	closeStep(t, admin, s["build"].ID, "done")
	closeStep(t, admin, s["device"].ID, "done")
	closeOutcome(t, admin, s["review"].ID, "reject")

	got := showRun(t, admin, r.Run.ID)
	gs := stepByName(t, got)
	for _, name := range []string{"rollout", "accept"} {
		assert.Equal(t, domain.StatusClosed, gs[name].Status, name)
		assert.Equal(t, domain.StepSkipped, gs[name].Resolution, name)
	}
	assert.Empty(t, readyIDs(t, admin))
	assert.Equal(t, domain.RunDone, runState(t, got), "skipped steps finish the run")
}

// TestRunGraphOutcomeErrors: --outcome is for steps and must be a word.
func TestRunGraphOutcomeErrors(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "graph", Vars: map[string]string{"issue": "9"}})
	err := admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: r.Steps[0].ID, Outcome: "Not A Word"}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid)
	err = admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: r.Run.ID, Outcome: "ok"}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Equal(t, domain.StatusOpen, showRun(t, admin, r.Run.ID).Steps[0].Status, "failed close leaves the step open")
}

// TestWaitResumeBusySession (JOB-120): session A parks X with resume,
// then claims Y. X's wait clears while A is mid-turn on Y, so X goes
// back to its pool instead of queueing behind Y, and a second, idle
// session claims it.
func TestWaitResumeBusySession(t *testing.T) {
	root, start := poolRoot(t, "1m")
	writePoolConfig(t, root, 2, "")
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	show := func(id string) rpc.ShowResult {
		var got rpc.ShowResult
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: id}, &got))
		return got
	}
	waiting := func(tk domain.Ticket) bool {
		var f struct {
			Wait *domain.Wait `json:"wait"`
		}
		return json.Unmarshal(tk.Fields, &f) == nil && f.Wait != nil
	}

	park, err := json.Marshal(rpc.WaitAddParams{
		Reason: "CI on PR #5", Resume: true,
		Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success"}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "park"), park, 0o600))
	var x domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "x", Pool: "dev"}, &x))
	passEventually(t, root.Dir, func() bool {
		got := show(x.ID).Ticket
		return got.Status == domain.StatusOpen && waiting(got)
	}, "A parks X")
	var w struct {
		Wait domain.Wait `json:"wait"`
	}
	require.NoError(t, json.Unmarshal(show(x.ID).Ticket.Fields, &w))
	a := w.Wait.Session
	require.NotEmpty(t, a, "the wait names the parking session")

	// A claims Y and stays mid-turn on it.
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "block"), nil, 0o600))
	var y domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "y", Pool: "dev"}, &y))
	passEventually(t, root.Dir, func() bool {
		_, err := os.Stat(filepath.Join(root.Dir, "started"))
		got := show(y.ID).Ticket
		return err == nil && got.Status == domain.StatusInProgress && got.Holder == a
	}, "A works on Y")

	require.NoError(t, admin.Call(t.Context(), rpc.MethodWaitClear, rpc.WaitClearParams{ID: x.ID, Reason: "checks green"}, nil))
	got := show(x.ID)
	assert.False(t, waiting(got.Ticket))
	assert.Empty(t, got.Ticket.Holder, "not pre-assigned to busy A")
	require.NotEmpty(t, got.Comments)
	assert.Contains(t, got.Comments[len(got.Comments)-1].Body, "Session "+a+" is busy on "+y.ID)

	passEventually(t, root.Dir, func() bool {
		got := show(x.ID).Ticket
		return got.Status == domain.StatusInProgress && got.Holder != "" && got.Holder != a
	}, "an idle session claims X while A is busy on Y")
	assert.Equal(t, domain.StatusInProgress, show(y.ID).Ticket.Status, "A still on Y")

	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "go"), nil, 0o600))
	waitClosed(t, root, admin, x.ID)
	waitClosed(t, root, admin, y.ID)
}
