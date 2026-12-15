package runservice_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func (h *waitHarness) questionStep() (step, sess, q domain.Ticket) {
	h.t.Helper()
	run := storetest.CreateRun(h.t, h.st, "w", domain.RunRunning, nil)
	step = storetest.CreateTicket(h.t, h.st, store.NewTicket{
		Kind: domain.KindStep, Title: "await", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"await","index":0,"retries":3,"failures":0}`),
	})
	sess = storetest.CreateSession(h.t, h.st, "dev")
	_, h.claims[sess.ID] = storetest.Claim(h.t, h.st, step.ID, sess.ID)
	q = storetest.CreateTicket(h.t, h.st, store.NewTicket{
		Kind: domain.KindMessage, Title: "Question: approve?",
		Labels: []string{attention.NeedsHumanLabel, attention.QuestionLabel},
		Fields: json.RawMessage(`{"to":"` + question.To + `","from":"` + sess.ID + `"}`),
		Meta:   json.RawMessage(`{"question":{"ticket":"` + step.ID + `","session":"` + sess.ID + `"}}`),
	})
	return step, sess, q
}

func (h *waitHarness) parkOnQuestion(step, sess, q domain.Ticket, conds ...domain.WaitCond) {
	h.t.Helper()
	_, err := h.svc.WaitAdd(h.t.Context(), h.sessionCaller(sess), rpc.WaitAddParams{
		ID:     step.ID,
		Conds:  append([]domain.WaitCond{{Type: domain.WaitQuestion, Question: q.ID}}, conds...),
		Any:    len(conds) > 0,
		Resume: true,
		Reason: "sign-off " + q.ID,
	})
	require.NoError(h.t, err)
}

func (h *waitHarness) pumpTargetedWake() workflow.Pending {
	h.t.Helper()
	w := h.pump.Take()
	require.False(h.t, w.All)
	h.pump.Reconcile(h.t.Context(), h.host(), w)
	return w
}

// TestWaitWakeTargeted (#679): a wake for one PR evaluates only the
// waits on it; a run state change wakes the waits on that run.
func TestWaitWakeTargeted(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	h.svc.RemoveRunDir = func(string) {}
	h.svc.EscalationClosed = func(context.Context, domain.Ticket) {}
	ctx := t.Context()

	green := `[{"name":"build","bucket":"pass"}]`
	h.prs.set(recPR, `[[]]`, green)
	h.prs.mu.Lock()
	h.prs.pr["acme/widget#6"], h.prs.checks["acme/widget#6"] = recPR, green
	h.prs.mu.Unlock()

	park := func(n int) domain.Ticket {
		tk := h.task("t")
		_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{
			ID: tk.ID, Reason: "ci",
			Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: n, State: "success"}},
		})
		require.NoError(t, err)
		return tk
	}
	five, six := park(5), park(6)
	h.pump.Take()

	h.pump.Items([]domain.InboxItem{{Source: "github", RepoOrTeam: "Acme/Widget", Number: 5}})
	w := h.pump.Take()
	assert.False(t, w.All)
	h.pump.Reconcile(ctx, h.host(), w)
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, five.ID)), "PR 5's wait evaluated and cleared")
	assert.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, six.ID)), "PR 6's wait not evaluated")

	run := storetest.CreateRun(t, h.st, "w", domain.RunRunning, nil)
	f, err := domain.DecodeFields[domain.RunFields](run)
	require.NoError(t, err)
	_, err = h.svc.SetRunState(ctx, "controller", run, f, domain.RunDone, "")
	require.NoError(t, err)
	assert.True(t, h.pump.Take().Subjects[workflow.RunSubject(run.ID)], "run state change wakes its waits")

	h.pump.Items([]domain.InboxItem{{Source: "github", RepoOrTeam: "acme/widget"}})
	assert.True(t, h.pump.Take().Subjects[workflow.RepoSubject("acme/widget")], "an event with no number names the repo")

	h.pump.Items([]domain.InboxItem{{Source: "generic"}})
	assert.True(t, h.pump.Take().All, "an item with no subject wakes a full pass")
}

// TestWaitQuestionAnswered (JOB-202): a step parks on its question with
// resume; closing the question answered wakes the wait at once, clears it
// and hands the step back to the parking session with zero failures.
func TestWaitQuestionAnswered(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	step, sess, q := h.questionStep()
	h.parkOnQuestion(step, sess, q)

	got := storetest.Get(t, h.st, step.ID)
	require.NotNil(t, domain.WaitOf(got))
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.Empty(t, h.readyIDs(), "parked")
	h.pump.Take()

	// A full pass with the question open changes nothing.
	h.poll()
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, step.ID)))

	closed, err := store.Close(ctx, h.st, "admin", q.ID, nil, question.Resolution)
	require.NoError(t, err)
	h.svc.WakeQuestionClosed(closed)
	w := h.pumpTargetedWake()
	assert.True(t, w.Subjects[workflow.QuestionSubject(q.ID)], "closing the question wakes its waits")

	got = storetest.Get(t, h.st, step.ID)
	assert.Nil(t, domain.WaitOf(got))
	assert.Equal(t, sess.ID, got.Holder, "resume hands the step to the parking session")
	assert.Equal(t, []string{step.ID}, h.readyIDs())
	assert.Contains(t, h.lastComment(step.ID), "question "+q.ID+" closed (answered)")
	sf, err := domain.DecodeFields[domain.StepFields](got)
	require.NoError(t, err)
	assert.Equal(t, 0, sf.Failures)
}

// TestWaitQuestionAny (JOB-202): with --any and a PR head change, the
// answer alone clears the wait.
func TestWaitQuestionAny(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	h.prs.set(recPR, `[[]]`, `[]`)
	step, sess, q := h.questionStep()
	h.parkOnQuestion(step, sess, q, domain.WaitCond{Type: domain.WaitPR, Repo: "acme/widget", PR: 5, State: "head_changed"})
	h.pump.Take()

	h.poll()
	w := domain.WaitOf(storetest.Get(t, h.st, step.ID))
	require.NotNil(t, w, "neither holds")
	assert.Equal(t, domain.WaitAny, w.Mode)

	closed, err := store.Close(ctx, h.st, "admin", q.ID, nil, question.Resolution)
	require.NoError(t, err)
	h.svc.WakeQuestionClosed(closed)
	h.pumpTargetedWake()

	got := storetest.Get(t, h.st, step.ID)
	assert.Nil(t, domain.WaitOf(got))
	assert.Equal(t, sess.ID, got.Holder)
}

// TestWaitQuestionDismissed (JOB-202): a question closed without an
// answer (dismissed or cancelled through close, withdrawn by CloseDerived)
// also clears the wait.
func TestWaitQuestionDismissed(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	h.svc.EscalationClosed = func(context.Context, domain.Ticket) {}
	ctx := t.Context()

	for _, resolution := range []string{"dismissed", "cancelled", runservice.ResolutionWithdrawn} {
		step, sess, q := h.questionStep()
		h.parkOnQuestion(step, sess, q)
		h.pump.Take()

		if resolution == runservice.ResolutionWithdrawn {
			h.svc.CloseDerived(ctx, q, runservice.ResolutionWithdrawn, "asked ticket closed", true)
		} else {
			closed, err := store.Close(ctx, h.st, "admin", q.ID, nil, resolution)
			require.NoError(t, err)
			h.svc.WakeQuestionClosed(closed)
		}
		h.pumpTargetedWake()

		got := storetest.Get(t, h.st, step.ID)
		assert.Nil(t, domain.WaitOf(got), resolution)
		assert.Contains(t, h.lastComment(step.ID), "question "+q.ID+" closed ("+resolution+")")
	}
}

// TestWaitQuestionValidate (JOB-202): the id must be a question ticket in
// the ticket's project; a question that is already closed is accepted and
// the wait clears on its first evaluation.
func TestWaitQuestionValidate(t *testing.T) {
	t.Parallel()
	h := newWaitHarness(t)
	ctx := t.Context()
	step, sess, q := h.questionStep()
	add := func(sc runservice.Caller, id string) error {
		_, err := h.svc.WaitAdd(ctx, sc, rpc.WaitAddParams{
			ID: step.ID, Reason: "q",
			Conds: []domain.WaitCond{{Type: domain.WaitQuestion, Question: id}},
		})
		return err
	}

	require.ErrorIs(t, add(h.admin(), ""), domain.ErrInvalid, "no id")
	require.ErrorIs(t, add(h.admin(), "js-nope"), domain.ErrInvalid, "not a ticket")
	require.ErrorIs(t, add(h.admin(), step.ID), domain.ErrInvalid, "a ticket, not a question")
	assert.ErrorContains(t, add(h.admin(), step.ID), "is not a question")
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, step.ID)), "refused waits park nothing")

	other := storetest.CreateTicket(t, h.st, store.NewTicket{
		Project: "other", Kind: domain.KindMessage, Title: "Question: x",
		Fields: json.RawMessage(`{"to":"` + question.To + `"}`),
		Meta:   json.RawMessage(`{"question":{"ticket":"` + step.ID + `"}}`),
	})
	require.ErrorIs(t, add(h.sessionCaller(sess), other.ID), rpc.ErrForbidden, "another project's question")
	require.ErrorIs(t, add(h.admin(), other.ID), rpc.ErrForbidden, "even for admin, the wait is for this ticket's project")
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, step.ID)))

	storetest.Close(t, h.st, q.ID, question.Resolution)
	require.NoError(t, add(h.sessionCaller(sess), q.ID))
	require.NotNil(t, domain.WaitOf(storetest.Get(t, h.st, step.ID)))
	h.poll()
	assert.Nil(t, domain.WaitOf(storetest.Get(t, h.st, step.ID)), "already closed: clears on the first evaluation")
}

type lockedBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type outageLinearHost struct {
	linearsvc.Host
	cfg    *config.Config
	clk    *clock.Fake
	log    *slog.Logger
	client *linear.Client
}

func (h *outageLinearHost) Config() *config.Config       { return h.cfg }
func (h *outageLinearHost) Now() time.Time               { return h.clk.Now() }
func (h *outageLinearHost) Log() *slog.Logger            { return h.log }
func (h *outageLinearHost) Client(string) *linear.Client { return h.client }

type outageLinearSource struct{ svc *linearsvc.Service }

func (s outageLinearSource) IssueContext(ctx context.Context, key string) (linear.Context, error) {
	var is linear.Context
	err := s.svc.DoKey(ctx, key, func(ctx context.Context, cl *linear.Client) error {
		var err error
		is, err = cl.GetContext(ctx, key, false)
		return err
	})
	return is, err
}

// TestLinearOutageWaits (JOB-118): while Linear hangs, a wait pass still
// clears the non-Linear waits, sends one request for the identity (the
// rest back off), and logs one WARN for the outage and no per-wait
// error. When Linear answers again after the backoff, the Linear waits
// resolve and the recovery is logged once.
func TestLinearOutageWaits(t *testing.T) {
	t.Parallel()
	var hang atomic.Bool
	var reqs atomic.Int32
	hang.Store(true)
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.Add(1)
		// Read the body first: only then does the server see the client
		// give up and cancel r.Context().
		b, _ := io.ReadAll(r.Body)
		if hang.Load() {
			<-r.Context().Done()
			return
		}
		var q struct {
			Variables struct {
				ID string `json:"id"`
			} `json:"variables"`
		}
		_ = json.Unmarshal(b, &q)
		_, _ = w.Write([]byte(`{"data":{"issue":{"id":"i","identifier":"` + q.Variables.ID + `","title":"t","description":"",` +
			`"state":{"name":"Done","type":"completed"},"team":{"key":"ENG"},"labels":{"nodes":[]},"children":{"nodes":[]},` +
			`"relations":{"nodes":[]},"inverseRelations":{"nodes":[]},"comments":{"nodes":[]}}}}`))
	}))
	t.Cleanup(gql.Close)

	h := newWaitHarness(t)
	var logs lockedBuf
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	h.svc.Log = logger

	cfg := &config.Config{
		Identities: map[string]config.Identity{
			"lin": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}},
		},
	}
	linSvc := linearsvc.New(&outageLinearHost{
		cfg:    cfg,
		clk:    h.clk,
		log:    logger,
		client: linear.New(gql.URL, apicall.Static("lin_api_test")),
	})
	linSvc.SetRequestTimeout(100 * time.Millisecond)

	ctx := t.Context()
	park := func(title string, cd domain.WaitCond) domain.Ticket {
		tk := h.task(title)
		_, err := h.svc.WaitAdd(ctx, h.admin(), rpc.WaitAddParams{ID: tk.ID, Reason: title, Conds: []domain.WaitCond{cd}})
		require.NoError(t, err)
		return tk
	}
	run := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindRun, Title: "dep", Fields: json.RawMessage(`{"workflow":"w","state":"done"}`),
	})
	st := park("state", domain.WaitCond{Type: domain.WaitLinearState, Thread: "ENG-1", State: "done"})
	lb := park("label", domain.WaitCond{Type: domain.WaitLinearLabel, Thread: "ENG-2", Label: "blocked", Absent: true})
	rn := park("run", domain.WaitCond{Type: domain.WaitRun, Run: run.ID, State: "done"})

	wh := h.live.WaitHost(h.prs, outageLinearSource{svc: linSvc}, h.replies)
	poll := func() { h.pump.Reconcile(ctx, wh, workflow.Pending{All: true}) }
	warns := func() int { return strings.Count(logs.String(), `msg="linear unavailable"`) }

	poll()
	assert.Equal(t, []string{rn.ID}, h.readyIDs(), "the run wait clears in the same pass")
	assert.Equal(t, int32(1), reqs.Load(), "the second Linear wait backs off instead of waiting out a timeout")
	assert.Equal(t, 1, warns())
	assert.NotContains(t, logs.String(), "waits: evaluate")

	poll()
	assert.Equal(t, int32(1), reqs.Load(), "still backing off")
	assert.Equal(t, 1, warns(), "one WARN per outage, not per pass")

	hang.Store(false)
	h.clk.Advance(linearsvc.BackoffFirst)
	poll()
	assert.ElementsMatch(t, []string{rn.ID, st.ID, lb.ID}, h.readyIDs())
	assert.Equal(t, 1, warns())
	assert.Equal(t, 1, strings.Count(logs.String(), `msg="linear recovered"`))
}
