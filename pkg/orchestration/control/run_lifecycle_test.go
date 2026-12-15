package control_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func commentBodies(t *testing.T, admin *rpc.Client, id string) []string {
	t.Helper()
	var out []string
	for _, c := range getTicket(t, admin, id).Comments {
		out = append(out, c.Body)
	}
	return out
}

func failReview(t *testing.T, admin *rpc.Client, review string) {
	t.Helper()
	closeStep(t, admin, review, "failed")
	closeStep(t, admin, review, "failed")
}

// TestDerivedEscalationsClose escalates a run twice and finishes it: the
// first escalation closes superseded when the run is resumed, the second
// when the run finishes (JOB-195).
func TestDerivedEscalationsClose(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "78"}})
	closeStep(t, admin, r.Steps[0].ID, "done")
	review := r.Steps[1].ID
	failReview(t, admin, review)
	esc := escalations(t, admin, r.Run.ID)
	require.Len(t, esc, 1)
	assert.Equal(t, domain.StatusOpen, esc[0].Status, "open while the run needs a human")
	pass(t, admin, 2)
	assert.Equal(t, domain.StatusOpen, getTicket(t, admin, esc[0].ID).Ticket.Status, "a sweep leaves the current round")

	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID}, nil))
	first := getTicket(t, admin, esc[0].ID)
	assert.Equal(t, domain.StatusClosed, first.Ticket.Status)
	assert.Equal(t, "superseded", first.Ticket.Resolution)
	assert.Contains(t, commentBodies(t, admin, esc[0].ID), "run "+r.Run.ID+" resumed")

	failReview(t, admin, review)
	all := escalations(t, admin, r.Run.ID)
	require.Len(t, all, 2)
	var second domain.Ticket
	for _, e := range all {
		if e.ID != esc[0].ID {
			second = e
		}
	}
	assert.Equal(t, domain.StatusOpen, second.Status)

	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID}, nil))
	closeStep(t, admin, review, "done")
	closeStep(t, admin, r.Steps[2].ID, "done")
	pass(t, admin, 2)
	assert.Equal(t, "done", showRun(t, admin, r.Run.ID).Run.Resolution)
	for _, e := range []string{esc[0].ID, second.ID} {
		got := getTicket(t, admin, e)
		assert.Equal(t, domain.StatusClosed, got.Ticket.Status, e)
		assert.NotEmpty(t, commentBodies(t, admin, e), e)
	}
	assert.Equal(t, "superseded", getTicket(t, admin, esc[0].ID).Ticket.Resolution)
}

// TestDerivedEscalationHeld leaves an escalation a session holds open
// while the run lives, and closes it with a comment when the run is
// cancelled.
func TestDerivedEscalationHeld(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "79"}})
	closeStep(t, admin, r.Steps[0].ID, "done")
	review := r.Steps[1].ID
	failReview(t, admin, review)
	esc := escalations(t, admin, r.Run.ID)
	require.Len(t, esc, 1)
	claimAs(t, admin, esc[0].ID, "human-1")

	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID}, nil))
	pass(t, admin, 2)
	got := getTicket(t, admin, esc[0].ID)
	assert.Equal(t, domain.StatusInProgress, got.Ticket.Status, "held: not closed under its holder")
	assert.Equal(t, "human-1", got.Ticket.Holder)
	assert.Contains(t, commentBodies(t, admin, esc[0].ID), "run "+r.Run.ID+" resumed. Left open because human-1 holds it; close it when done.")
	assert.Len(t, commentBodies(t, admin, esc[0].ID), 1, "one comment, not one per sweep")

	// A new round supersedes the held one: still open, with a comment naming it.
	failReview(t, admin, review)
	var newest string
	for _, e := range escalations(t, admin, r.Run.ID) {
		if e.ID != esc[0].ID {
			newest = e.ID
		}
	}
	require.NotEmpty(t, newest)
	assert.Equal(t, domain.StatusInProgress, getTicket(t, admin, esc[0].ID).Ticket.Status)
	assert.Contains(t, commentBodies(t, admin, esc[0].ID), "superseded by "+newest+". Left open because human-1 holds it; close it when done.")

	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: r.Run.ID}, nil))
	got = getTicket(t, admin, esc[0].ID)
	assert.Equal(t, domain.StatusClosed, got.Ticket.Status)
	assert.Equal(t, domain.RunCancelled, got.Ticket.Resolution)
	assert.Contains(t, commentBodies(t, admin, esc[0].ID), "run "+r.Run.ID+" cancelled (closed while human-1 held it)")
}

// TestDerivedQuestionWithdrawn closes a question when the ticket it asks
// about closes without an answer.
func TestDerivedQuestionWithdrawn(t *testing.T) {
	admin := runRoot(t)
	task := createTicket(t, admin, rpc.CreateParams{Project: "js", Title: "work"})
	var rep rpc.ReportResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReport, rpc.ReportParams{ID: task.ID, State: rpc.ReportWaiting, Note: "waiting", Question: "which key?"}, &rep))
	require.NotNil(t, rep.Question)
	q := rep.Question.ID
	pass(t, admin, 2)
	assert.Equal(t, domain.StatusOpen, getTicket(t, admin, q).Ticket.Status, "open while its ticket is")

	closeStep(t, admin, task.ID, "done")
	pass(t, admin, 2)
	got := getTicket(t, admin, q)
	assert.Equal(t, domain.StatusClosed, got.Ticket.Status)
	assert.Equal(t, "withdrawn", got.Ticket.Resolution)
	assert.Contains(t, commentBodies(t, admin, q), "asked ticket "+task.ID+" closed (done)")
}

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

func TestRunGraph(t *testing.T) {
	admin := runRoot(t)
	t.Run("approve", func(t *testing.T) {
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
	})
	t.Run("reject", func(t *testing.T) {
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
	})
	t.Run("invalid outcome", func(t *testing.T) {
		r := startRun(t, admin, rpc.RunStartParams{Workflow: "graph", Vars: map[string]string{"issue": "9"}})
		err := admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: r.Steps[0].ID, Outcome: "Not A Word"}, nil)
		require.ErrorIs(t, err, domain.ErrInvalid)
		err = admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: r.Run.ID, Outcome: "ok"}, nil)
		require.ErrorIs(t, err, domain.ErrInvalid)
		assert.Equal(t, domain.StatusOpen, showRun(t, admin, r.Run.ID).Steps[0].Status, "failed close leaves the step open")
	})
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
	show := func(id string) rpc.ShowResult { return getTicket(t, admin, id) }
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
	testutil.WriteFile(t, filepath.Join(root.Dir, "park"), park, 0o600)
	x := createTicket(t, admin, rpc.CreateParams{Title: "x", Pool: "dev"})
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
	writeMarker(t, root, "block")
	y := createTicket(t, admin, rpc.CreateParams{Title: "y", Pool: "dev"})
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

	writeMarker(t, root, "go")
	waitClosed(t, root, admin, x.ID)
	waitClosed(t, root, admin, y.ID)
}
