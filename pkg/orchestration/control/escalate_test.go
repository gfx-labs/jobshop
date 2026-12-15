package control_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createTicket(t *testing.T, admin *rpc.Client, p rpc.CreateParams) domain.Ticket {
	t.Helper()
	var ticket domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, p, &ticket))
	return ticket
}

func getTicket(t *testing.T, admin *rpc.Client, id string) rpc.ShowResult {
	t.Helper()
	var r rpc.ShowResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: id}, &r))
	return r
}

func failures(t *testing.T, tk domain.Ticket) int {
	t.Helper()
	f, err := domain.DecodeFields[domain.StepFields](tk)
	require.NoError(t, err)
	return f.Failures
}

// escalations lists escalation tickets for run.
func escalations(t *testing.T, admin *rpc.Client, run string) []domain.Ticket {
	t.Helper()
	var all []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Label: "needs-human"}, &all))
	var out []domain.Ticket
	for _, x := range all {
		if x.Title == "Escalate run "+run {
			out = append(out, x)
		}
	}
	return out
}

// claimAs claims ticket id for holder through the admin socket.
func claimAs(t *testing.T, admin *rpc.Client, id, holder string) rpc.ClaimResult {
	t.Helper()
	var cl rpc.ClaimResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{ID: id, Holder: holder}, &cl))
	return cl
}

// TestStepFailureSources counts one failure for each source: close
// failed, CLI release, dead-session release, and lease expiry. Below the
// limit the step reopens with a comment naming the attempt.
func TestStepFailureSources(t *testing.T) {
	// A fake clock: step 3 advances it past the lease, so the lease never
	// expires mid-step under load (#314, #375).
	clk := clock.NewFake(time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC))
	admin := runRootLease(t, "2s", clk)
	// implement has retries: 3, so three failures reopen then exhaust.
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "5"}})
	step := r.Steps[0].ID

	// 1. Close failed.
	closeStep(t, admin, step, "failed")
	got := getTicket(t, admin, step)
	assert.Equal(t, domain.StatusOpen, got.Ticket.Status, "below the limit a failed close reopens")
	assert.Equal(t, 1, failures(t, got.Ticket))
	require.NotEmpty(t, got.Comments)
	assert.Contains(t, got.Comments[len(got.Comments)-1].Body, "Attempt 1 of 3 failed (closed failed)")

	// 2. CLI release while holding.
	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &sess))
	s := dial(t, sess.Socket)
	var cl rpc.ClaimResult
	require.NoError(t, s.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{}, &cl))
	require.Equal(t, step, cl.Ticket.ID)
	require.NoError(t, s.Call(t.Context(), rpc.MethodRelease, rpc.ReleaseParams{Reason: "stuck"}, nil))
	got = getTicket(t, admin, step)
	assert.Equal(t, 2, failures(t, got.Ticket))
	assert.Contains(t, got.Comments[len(got.Comments)-1].Body, "Attempt 2 of 3 failed (released: stuck)")

	// 3. Lease expiry, swept on the tick, exhausts the step.
	claimAs(t, admin, step, "js-gone")
	clk.Advance(3 * time.Second)
	passUntil(t, admin, func() bool {
		return getTicket(t, admin, step).Ticket.Status == domain.StatusClosed
	}, "lease expiry closes the step")
	got = getTicket(t, admin, step)
	assert.Equal(t, "failed", got.Ticket.Resolution)
	assert.Equal(t, 3, failures(t, got.Ticket))
	assert.Contains(t, got.Comments[len(got.Comments)-1].Body, "lease_expired")
	assert.Contains(t, got.Comments[len(got.Comments)-1].Body, "Retry limit 3 reached")
	passUntil(t, admin, func() bool {
		return runState(t, showRun(t, admin, r.Run.ID)) == domain.RunNeedsHuman
	}, "run needs a human")
}

// TestStepFailureDeadSession counts a release of a dead session's claim,
// and does not count a pre-assignment the session never claimed.
func TestStepFailureDeadSession(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "5"}})
	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &sess))
	claimAs(t, admin, r.Steps[0].ID, sess.Ticket.ID)
	// Pre-assign step 2 to the same session: never claimed, so no failure.
	holder := sess.Ticket.ID
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketUpdate, rpc.UpdateParams{ID: r.Steps[1].ID, Holder: &holder}, nil))

	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: sess.Ticket.ID}, nil))
	got := getTicket(t, admin, r.Steps[0].ID)
	assert.Equal(t, domain.StatusOpen, got.Ticket.Status)
	assert.Equal(t, 1, failures(t, got.Ticket))
	assert.Contains(t, got.Comments[len(got.Comments)-1].Body, "session closed")
	assert.Equal(t, 0, failures(t, getTicket(t, admin, r.Steps[1].ID).Ticket))
}

// TestStepEscalation closes the step failed at its limit, sets the run to
// needs_human and files exactly one escalation ticket in escalate_pool.
func TestStepEscalation(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "77"}})
	closeStep(t, admin, r.Steps[0].ID, "done")
	review := r.Steps[1].ID
	require.NoError(t, admin.Call(t.Context(), rpc.MethodCommentAdd, rpc.CommentParams{ID: review, Body: "CI red on lint"}, nil))
	closeStep(t, admin, review, "failed")
	assert.Empty(t, escalations(t, admin, r.Run.ID), "below the limit no escalation")
	closeStep(t, admin, review, "failed")

	got := getTicket(t, admin, review)
	assert.Equal(t, domain.StatusClosed, got.Ticket.Status)
	assert.Equal(t, "failed", got.Ticket.Resolution)
	run := showRun(t, admin, r.Run.ID)
	assert.Equal(t, domain.RunNeedsHuman, runState(t, run))
	assert.Equal(t, domain.StatusOpen, run.Run.Status, "the run stays open")
	assert.Empty(t, readyIDs(t, admin), "deploy stays blocked")

	esc := escalations(t, admin, r.Run.ID)
	require.Len(t, esc, 1)
	e := esc[0]
	assert.Equal(t, "dev", e.Pool, "escalate_pool")
	assert.Equal(t, domain.KindTask, e.Kind)
	assert.JSONEq(t, `{"github":{"repo":"acme/widget","issue":77},"run":{"id":"`+r.Run.ID+`","workflow":"pr","escalation":"`+r.Run.ID+`/1"}}`, string(e.Meta))
	assert.Contains(t, e.Body, "Step 1 review")
	assert.Contains(t, e.Body, "failed, failures 2/2")
	assert.Contains(t, e.Body, "CI red on lint")
	assert.Contains(t, e.Body, "Retry limit 2 reached")
	assert.Equal(t, 3, strings.Count(e.Body[strings.Index(e.Body, "Step 1 review"):strings.Index(e.Body, "Step 2")], "\n- ["),
		"last 3 comments of the step")

	// Ticks repair but never duplicate.
	pass(t, admin, 3)
	assert.Len(t, escalations(t, admin, r.Run.ID), 1)
	// Closing the escalation does not file another for the same episode.
	closeStep(t, admin, e.ID, "done")
	pass(t, admin, 2)
	assert.Len(t, escalations(t, admin, r.Run.ID), 1)

	// A resumed run that exhausts again is a new episode: one more ticket.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID}, nil))
	closeStep(t, admin, review, "failed")
	closeStep(t, admin, review, "failed")
	assert.Len(t, escalations(t, admin, r.Run.ID), 2)
}

// TestStepCloseFreeText refuses a step close with a resolution the run
// engine does not act on, so the step stays held and the run moves on once
// it is closed done (JOB-92). skipped is the controller's.
func TestStepCloseFreeText(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "92"}})
	step := r.Steps[0].ID
	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &sess))
	s := dial(t, sess.Socket)
	var cl rpc.ClaimResult
	require.NoError(t, s.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{}, &cl))
	require.Equal(t, step, cl.Ticket.ID)

	for _, res := range []string{"looks good, approved", domain.StepSkipped} {
		err := s.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{Resolution: res, Outcome: "approved"}, nil)
		require.ErrorIs(t, err, domain.ErrInvalid, res)
		require.ErrorContains(t, err, "comment")
	}
	err := admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: step, Resolution: "lgtm"}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid, "admin free text is refused too")
	got := getTicket(t, admin, step).Ticket
	assert.Equal(t, domain.StatusInProgress, got.Status, "a refused close leaves the step held")
	f, err := domain.DecodeFields[domain.StepFields](got)
	require.NoError(t, err)
	assert.Empty(t, f.Outcome, "a refused close sets no outcome")

	require.NoError(t, s.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{Resolution: "done"}, nil))
	assert.Equal(t, domain.StatusOpen, getTicket(t, admin, r.Steps[1].ID).Ticket.Status, "the next step opens")
}

// TestStepRebaseNoFailure closes review for a conflict with master more
// times than its retry limit without escalating; a real finding still
// counts (#424).
func TestStepRebaseNoFailure(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "77"}})
	closeStep(t, admin, r.Steps[0].ID, "done")
	review := r.Steps[1].ID
	for range 5 {
		closeStep(t, admin, review, domain.ResolutionRebase)
	}
	assert.Equal(t, domain.StatusOpen, getTicket(t, admin, review).Ticket.Status)
	assert.Equal(t, domain.RunRunning, runState(t, showRun(t, admin, r.Run.ID)))
	assert.Empty(t, escalations(t, admin, r.Run.ID))

	closeStep(t, admin, review, "failed")
	assert.Equal(t, domain.RunRunning, runState(t, showRun(t, admin, r.Run.ID)), "one finding is below the limit")
	closeStep(t, admin, review, "failed")
	assert.Equal(t, domain.RunNeedsHuman, runState(t, showRun(t, admin, r.Run.ID)))
	assert.Len(t, escalations(t, admin, r.Run.ID), 1)
}

// A deliver -> review -> merge workflow, with a review
// round cap of 2 (JOB-98).
const requestChangesYAML = `projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
pools:
  dev: {project: js, agent: fake, max_sessions: 1, idle_timeout: 1m, dir: %q}
  humans: {project: js, agent: fake, max_sessions: 0, dir: %q}
workflows:
  pr-work:
    vars: [task]
    escalate_pool: humans
    steps:
      - {id: deliver, pool: dev, title: "Deliver {{.task}}", prompt: x}
      - {id: review, pool: dev, title: "Review {{.task}}", prompt: x, max_review_rounds: 2}
      - {id: merge, pool: dev, title: "Merge {{.task}}", prompt: x}
`

// TestRequestChanges (JOB-98): with the in-process agent, review closes
// request_changes, deliver reopens with the findings in its prompt, the
// second review approves and the run finishes, with no failure counted.
// A reviewer that keeps requesting changes past its cap sends the run to
// needs_human.
func TestRequestChanges(t *testing.T) {
	root, start := poolRoot(t, "1m")
	require.NoError(t, os.WriteFile(root.Config(), fmt.Appendf(nil, requestChangesYAML, os.Args[0], root.Dir, root.Dir), 0o600))
	_, err := config.LoadFile(root.Config())
	require.NoError(t, err)
	rounds := filepath.Join(root.Dir, "request_changes")
	require.NoError(t, os.WriteFile(rounds, []byte("1"), 0o600))
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())

	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"task": "one round"}, Key: "one"})
	passEventually(t, root.Dir, func() bool { return showRun(t, admin, r.Run.ID).Run.Status == domain.StatusClosed }, "run did not finish after one review round")
	got := showRun(t, admin, r.Run.ID)
	assert.Equal(t, "done", got.Run.Resolution)
	s := stepByName(t, got)
	for n, st := range s {
		assert.Equal(t, "done", st.Resolution, n)
		assert.Zero(t, failures(t, st), n)
	}
	rf, err := domain.DecodeFields[domain.StepFields](s["review"])
	require.NoError(t, err)
	assert.Equal(t, 1, rf.ReviewRounds)
	assert.Equal(t, "deliver", rf.OnRequestChanges, "default: the previous step")
	df, err := domain.DecodeFields[domain.StepFields](s["deliver"])
	require.NoError(t, err)
	assert.Nil(t, df.Changes, "cleared when deliver closed done")

	// The reopened deliver turn carried the findings in its prompt.
	b, err := os.ReadFile(filepath.Join(root.Dir, "prompts"))
	require.NoError(t, err)
	var deliverTurns []string
	for line := range strings.Lines(string(b)) {
		if strings.Contains(line, `# Deliver one round`) {
			deliverTurns = append(deliverTurns, line)
		}
	}
	require.Len(t, deliverTurns, 2, "deliver ran twice")
	assert.NotContains(t, deliverTurns[0], "Changes requested")
	assert.Contains(t, deliverTurns[1], "# Changes requested")
	assert.Contains(t, deliverTurns[1], "review round 1 of 2")
	assert.Contains(t, deliverTurns[1], "finding 1: handle the empty case")

	// Over the cap: rounds 1 and 2 reopen deliver, round 3 escalates.
	require.NoError(t, os.WriteFile(rounds, []byte("10"), 0o600))
	r = startRun(t, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"task": "endless"}, Key: "endless"})
	// The controller sets needs_human, then files the escalation ticket in
	// a later write, so wait for both (#923).
	passEventually(t, root.Dir, func() bool {
		return runState(t, showRun(t, admin, r.Run.ID)) == domain.RunNeedsHuman && len(escalations(t, admin, r.Run.ID)) > 0
	}, "run did not reach needs_human with an escalation")
	s = stepByName(t, showRun(t, admin, r.Run.ID))
	assert.Equal(t, domain.ResolutionRequestChanges, s["review"].Resolution)
	rf, err = domain.DecodeFields[domain.StepFields](s["review"])
	require.NoError(t, err)
	assert.Equal(t, 3, rf.ReviewRounds)
	assert.Zero(t, rf.Failures)
	assert.Equal(t, "done", s["deliver"].Resolution, "deliver is not reopened past the cap")
	assert.Equal(t, domain.StatusOpen, s["merge"].Status)
	esc := escalations(t, admin, r.Run.ID)
	require.Len(t, esc, 1)
	assert.Contains(t, esc[0].Body, "past its review round limit")
	assert.Contains(t, esc[0].Body, "review rounds 3/2")
}

// TestRequestChangesRejected: request_changes needs findings, a step to
// reopen and a closed target; a refused close changes nothing.
func TestRequestChangesRejected(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "7"}})
	impl, review := r.Steps[0].ID, r.Steps[1].ID
	call := func(id, comment string) error {
		return admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: id, Resolution: domain.ResolutionRequestChanges, Comment: comment}, nil)
	}
	require.ErrorIs(t, call(impl, "x"), domain.ErrInvalid, "the first step has no step to send changes to")
	require.ErrorIs(t, call(review, "x"), domain.ErrInvalid, "implement is not finished")
	closeStep(t, admin, impl, "done")
	require.ErrorIs(t, call(review, "  "), domain.ErrInvalid, "findings are required")
	err := admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: review, Resolution: "failed", Outcome: domain.ResolutionRequestChanges}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid, "outcome request_changes with another resolution")
	assert.Equal(t, domain.StatusOpen, getTicket(t, admin, review).Ticket.Status)
	assert.Equal(t, domain.StatusClosed, getTicket(t, admin, impl).Ticket.Status)

	// --outcome request_changes is the same close.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: review, Outcome: domain.ResolutionRequestChanges, Comment: "rename x"}, nil))
	sh := getTicket(t, admin, impl)
	assert.Equal(t, domain.StatusOpen, sh.Ticket.Status)
	f, err := domain.DecodeFields[domain.StepFields](sh.Ticket)
	require.NoError(t, err)
	require.NotNil(t, f.Changes)
	assert.Equal(t, "rename x", f.Changes.Findings)
	assert.Equal(t, 3, f.Changes.Max, "default cap")
	rs := getTicket(t, admin, review)
	assert.Equal(t, domain.StatusOpen, rs.Ticket.Status)
	require.NotEmpty(t, rs.Comments)
	assert.Contains(t, rs.Comments[0].Body, "Changes requested:\n\nrename x")
	assert.Equal(t, domain.RunRunning, runState(t, showRun(t, admin, r.Run.ID)))
}

// TestHandoff checks that a session hands off its own ticket in one
// write (#492): pool, release, fence and note land in a single revision,
// so no history entry shows the ticket held in the new pool.
func TestHandoff(t *testing.T) {
	admin := runRoot(t)
	ctx := t.Context()
	var a, b domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "a", Pool: "dev"}, &a))
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "b", Pool: "dev"}, &b))

	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &sess))
	s := dial(t, sess.Socket)
	var cl rpc.ClaimResult
	require.NoError(t, s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: a.ID}, &cl))
	other := claimAs(t, admin, b.ID, "js-other")

	// Another session's ticket is forbidden and left untouched.
	err := s.Call(ctx, rpc.MethodHandoff, rpc.HandoffParams{ID: b.ID, Pool: "refinery"}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden)
	got := getTicket(t, admin, b.ID)
	assert.Equal(t, "dev", got.Ticket.Pool)
	assert.Equal(t, "js-other", got.Ticket.Holder)

	err = s.Call(ctx, rpc.MethodHandoff, rpc.HandoffParams{Pool: "nope"}, nil)
	require.Error(t, err, "unknown pool")

	before := getTicket(t, admin, a.ID).Ticket
	require.NoError(t, s.Call(ctx, rpc.MethodHandoff, rpc.HandoffParams{Pool: "refinery", Note: "needs review"}, nil))
	got = getTicket(t, admin, a.ID)
	assert.Equal(t, "refinery", got.Ticket.Pool)
	assert.Equal(t, domain.StatusOpen, got.Ticket.Status)
	assert.Empty(t, got.Ticket.Holder)
	assert.Greater(t, got.Ticket.Fence, cl.Claim.Fence)
	assert.Equal(t, before.Revision+1, got.Ticket.Revision, "one write")
	require.NotEmpty(t, got.Comments)
	assert.Equal(t, "needs review", got.Comments[len(got.Comments)-1].Body)
	for _, h := range got.History {
		assert.NotEqual(t, "update", h.Op, "handoff wrote a separate update")
	}

	// The old claim is fenced out.
	require.Error(t, s.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: a.ID}, nil))

	// Admin may hand off any ticket.
	require.NoError(t, admin.Call(ctx, rpc.MethodHandoff, rpc.HandoffParams{ID: b.ID, Pool: "refinery"}, nil))
	got = getTicket(t, admin, b.ID)
	assert.Equal(t, "refinery", got.Ticket.Pool)
	assert.Empty(t, got.Ticket.Holder)
	assert.Greater(t, got.Ticket.Fence, other.Claim.Fence)
}
