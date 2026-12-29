package control

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func TestReportQuestionAnswer(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	run := storetest.CreateRun(t, c.store, "work", "w1", nil)
	step := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindStep, Title: "do", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"do"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"acme/widget","issue":1}}`),
	})
	sess := fakeAgentSession(t, c)
	mustClaim(t, c, step.ID, sess.ID)
	sc := sessScope(sess)
	admin := scope{admin: true, actor: "admin"}

	_, err := c.report(ctx, sc, rpc.ReportParams{State: "stuck"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// blocked labels the ticket and preserves existing pack meta.
	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportBlocked, Note: "needs #12"})
	require.NoError(t, err)
	got := mustGet(t, c, step.ID)
	assert.Contains(t, got.Labels, triggers.BlockedLabel)
	rm, ok := conversation.ReportOf(got)
	require.True(t, ok)
	assert.Equal(t, "needs #12", rm.Note)
	assert.Contains(t, string(got.Meta), `"github"`)

	// waiting with a question files a needs-human question and clears blocked.
	out, err := c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Note: "base?", Question: "Which base branch?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	require.NotNil(t, q)
	assert.Equal(t, domain.KindMessage, q.Kind)
	assert.Contains(t, q.Labels, triggers.NeedsHumanLabel)
	qm, ok := question.Of(*q)
	require.True(t, ok)
	assert.Equal(t, step.ID, qm.Ticket)
	assert.Equal(t, sess.ID, qm.Session)
	assert.Contains(t, qm.Context, "- Ticket: "+step.ID)
	assert.Contains(t, qm.Context, "report blocked: needs #12")
	assert.NotContains(t, mustGet(t, c, step.ID).Labels, triggers.BlockedLabel)
	assert.Empty(t, messagesTo(t, c, sess.ID))

	// Sessions cannot answer without grant; admin answers, notifies session, updates report, closes question.
	_, err = c.answerQuestion(ctx, sc, rpc.AnswerParams{ID: q.ID, Text: "main"})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	ans, err := c.answerQuestion(ctx, admin, rpc.AnswerParams{ID: q.ID, Text: "use main", From: "@op"})
	require.NoError(t, err)
	ar := ans.(rpc.AnswerResult)
	assert.Equal(t, question.Resolution, ar.Question.Resolution)
	require.NotNil(t, ar.Message)
	mf, err := domain.DecodeFields[domain.MessageFields](*ar.Message)
	require.NoError(t, err)
	assert.Equal(t, domain.MessageFields{To: sess.ID, From: "@op"}, mf)
	assert.Equal(t, "use main", ar.Message.Body)
	require.Len(t, messagesTo(t, c, sess.ID), 1)
	rm, _ = conversation.ReportOf(mustGet(t, c, step.ID))
	assert.Equal(t, rpc.ReportProgress, rm.State)
	cs := mustComments(t, c, step.ID)
	assert.Contains(t, cs[len(cs)-1].Body, "use main")
	_, err = c.answerQuestion(ctx, admin, rpc.AnswerParams{ID: q.ID, Text: "again"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// Invalid question/options/until/wait combinations fail validation and leave no question behind.
	six := make([]domain.QuestionOption, 6)
	for i := range six {
		six[i].Title = "o"
	}
	until := clk.now().Add(2 * time.Hour)
	beforeMsgs := mustList(t, c, store.Filter{Kind: domain.KindMessage})
	for _, bad := range []rpc.ReportParams{
		{State: rpc.ReportWaiting, Context: "a\nb"},
		{State: rpc.ReportWaiting, Options: []domain.QuestionOption{{Title: "a"}}},
		{State: rpc.ReportWaiting, Question: "q", Options: six},
		{State: rpc.ReportWaiting, Question: "q", Options: []domain.QuestionOption{{Title: " "}}},
		{State: rpc.ReportWaiting, Question: "q", Options: []domain.QuestionOption{{Title: "two\nlines"}}},
		{State: rpc.ReportReady, Until: &until},
		{State: rpc.ReportProgress, Note: "x", Wait: true},
		{State: rpc.ReportWaiting, Note: "x", Wait: true},
		{State: rpc.ReportWaiting, Note: "x", Wait: true, Question: "q?", Context: "a\nb", Until: &until},
	} {
		_, err = c.report(ctx, sc, bad)
		require.ErrorIs(t, err, domain.ErrInvalid, "%+v", bad)
	}
	afterMsgs := mustList(t, c, store.Filter{Kind: domain.KindMessage})
	assert.Len(t, afterMsgs, len(beforeMsgs), "refused reports leave no question behind")

	// waiting --until releases the ticket deferred.
	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Note: "CI", Until: &until})
	require.NoError(t, err)
	got = mustGet(t, c, step.ID)
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.Equal(until))
}

func TestDecisionResolveAndGrants(t *testing.T) {
	t.Parallel()
	seedProposal := func(c *Controller, clk *scanClock) (domain.Ticket, domain.Ticket, domain.Ticket) {
		d := mkTicket(t, c, store.NewTicket{
			Title: "Proposed target: v0.5.0 (#56)", Pool: "dev",
			Labels: []string{attention.ProposedLabel},
			Meta:   json.RawMessage(`{"github":{"repo":"acme/app","issue":56}}`),
		})
		parked := mkTicket(t, c, store.NewTicket{
			Title: "Plan: waiting on approval of acme/app#56", Pool: "dev", DeferUntil: clk.now().Add(24 * time.Hour),
		})
		other := mkTicket(t, c, store.NewTicket{
			Title: "Unrelated #560", Pool: "dev", DeferUntil: clk.now().Add(24 * time.Hour),
		})
		return d, parked, other
	}

	for _, tc := range []struct {
		action     string
		resolution string
		wantGH     int
	}{
		{rpc.DecisionApprove, "approved", 3},
		{rpc.DecisionReject, "rejected", 2},
		{rpc.DecisionDismiss, "dismissed", 0},
	} {
		t.Run(tc.action, func(t *testing.T) {
			t.Parallel()
			var ghCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				ghCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{}`))
			}))
			t.Cleanup(srv.Close)

			c, clk, _ := scanController(t)
			c.metrics = testMetrics(t)
			cfg := &config.Config{
				DefaultProject: "js",
				Projects:       map[string]config.Project{"js": {}},
				Pools:          map[string]config.Pool{"dev": {Project: "js"}},
				Identities: map[string]config.Identity{
					"gh": {Kind: config.IdentityGitHubToken, Repos: []string{"acme/app"}, APIURL: srv.URL},
				},
			}
			installConfig(t, c, cfg)
			c.clients.github = map[string]*github.Client{"gh": github.New(srv.URL, apicall.Static("ghp_x"))}

			ctx := t.Context()
			d, parked, other := seedProposal(c, clk)
			out, err := c.decisionResolve(ctx, scope{admin: true, actor: "desk:alice"}, rpc.DecisionResolveParams{ID: d.ID, Action: tc.action, Note: "go"})
			require.NoError(t, err)
			res := out.(rpc.DecisionResolveResult)
			assert.Equal(t, tc.resolution, res.Ticket.Resolution)
			assert.Equal(t, []string{parked.ID}, res.Undeferred)
			assert.Equal(t, int32(tc.wantGH), ghCalls.Load())
			assert.True(t, mustGet(t, c, parked.ID).DeferUntil.IsZero())
			assert.True(t, mustGet(t, c, other.ID).DeferUntil.After(clk.now()), "#560 is not #56")

			// Second resolve fails with ErrClosed.
			_, err = c.decisionResolve(ctx, scope{admin: true, actor: "x"}, rpc.DecisionResolveParams{ID: d.ID, Action: tc.action})
			require.ErrorIs(t, err, domain.ErrClosed)
		})
	}

	t.Run("grants and project scope", func(t *testing.T) {
		t.Parallel()
		c, clk, _ := scanController(t)
		c.metrics = testMetrics(t)
		ctx := t.Context()
		d, parked, _ := seedProposal(c, clk)
		sc := scope{actor: "js-s1", session: "js-s1", project: "js", pool: "dev"}
		_, err := c.decisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionDismiss})
		require.ErrorIs(t, err, rpc.ErrForbidden)
		_, err = c.ticketUndefer(ctx, sc, rpc.IDParams{ID: parked.ID})
		require.ErrorIs(t, err, rpc.ErrForbidden)

		cfg := *c.config()
		cfg.Pools = map[string]config.Pool{"dev": {Project: "js", Admin: []string{grantTicketUndefer, grantDecisionResolve}}}
		installConfig(t, c, &cfg)
		out, err := c.ticketUndefer(ctx, sc, rpc.IDParams{ID: parked.ID})
		require.NoError(t, err)
		assert.True(t, out.(domain.Ticket).DeferUntil.IsZero())
		_, err = c.ticketUndefer(ctx, scope{actor: "x", session: "x", project: "other", pool: "dev"}, rpc.IDParams{ID: parked.ID})
		require.ErrorIs(t, err, rpc.ErrForbidden)
		_, err = c.decisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionDismiss})
		require.NoError(t, err)
	})
}

func TestRedactEvent(t *testing.T) {
	t.Parallel()
	red := redact.New([]string{"MY_API_TOKEN=env-secret-value-1234"})
	ev := rpc.SessionEvent{
		Text: "out " + fakeGHToken, Context: "env-secret-value-1234", Error: fakeGHToken,
		Tool: &rpc.ToolSummary{ID: "t1", Title: "curl -H " + fakeGHToken, Status: "completed"},
	}
	redactEvent(red, &ev)
	b, _ := json.Marshal(ev)
	assert.NotContains(t, string(b), fakeGHToken)
	assert.NotContains(t, string(b), "env-secret-value-1234")
	assert.Contains(t, ev.Text, redact.Mask)
	assert.Equal(t, "t1", ev.Tool.ID)
}

// TestSuspendedSessionsTakeNoSlot (JOB-189): a suspended or parked session
// does not count against the pool's human slot or counted sessions.
func TestSuspendedSessionsTakeNoSlot(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {MaxSessions: 1}},
	}
	ctx := t.Context()

	mk := func(f domain.SessionFields) domain.Ticket {
		f.Agent = "fake"
		b, err := json.Marshal(f)
		require.NoError(t, err)
		return mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Title: "s", Pool: "dev", Fields: b})
	}
	s1 := mk(domain.SessionFields{})
	mk(domain.SessionFields{})
	require.Error(t, c.humanSlot(ctx, cfg, "dev"), "two live sessions fill max_sessions + 1")

	update := func(f domain.SessionFields) {
		f.Agent = "fake"
		b, err := json.Marshal(f)
		require.NoError(t, err)
		_, err = c.store.Update(ctx, "test", s1.ID, store.Update{Fields: b})
		require.NoError(t, err)
	}
	update(domain.SessionFields{Suspended: true})
	require.NoError(t, c.humanSlot(ctx, cfg, "dev"), "a suspended chat takes no slot")
	update(domain.SessionFields{Suspended: true, Parked: "t-1"})
	require.NoError(t, c.humanSlot(ctx, cfg, "dev"), "nor does a parked session")

	open := mustList(t, c, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: "dev"})
	assert.Equal(t, 1, scaleplan.Counted(open))
}

func messageContext(t *testing.T, m domain.Ticket) string {
	t.Helper()
	f, err := domain.DecodeFields[domain.MessageFields](m)
	require.NoError(t, err)
	return f.Context
}

func chatContext(t *testing.T, c *Controller, sessionID string) string {
	t.Helper()
	var b strings.Builder
	for _, m := range messagesTo(t, c, sessionID) {
		if m.Status == domain.StatusClosed {
			continue
		}
		f, err := domain.DecodeFields[domain.MessageFields](m)
		require.NoError(t, err)
		b.WriteString(m.Title + "\n" + m.Body + "\n" + f.Context + "\n")
	}
	return b.String()
}

func chatSessions(t *testing.T, c *Controller, escID string) []domain.Ticket {
	t.Helper()
	all := mustList(t, c, store.Filter{Kind: domain.KindSession})
	var out []domain.Ticket
	for _, s := range all {
		f, err := domain.DecodeFields[domain.SessionFields](s)
		if err == nil && f.Key == conversation.EscalationPrefix+escID {
			out = append(out, s)
		}
	}
	return out
}

func escConfig() *config.Config {
	return &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools: map[string]config.Pool{
			"dev":  {Project: "js", Agent: "fake"},
			"plan": {Project: "js", Agent: "fake"},
			"chat": {Project: "js", Agent: "chatagent", Type: config.PoolChat},
		},
		Workflows: map[string]config.Workflow{
			"work": {
				Issue:        "n",
				Repo:         "acme/widget",
				EscalatePool: "plan",
				Escalate: &config.EscalationChat{
					ChatPool:   "chat",
					Prompt:     "Escalation {{.ticket}} for run {{.run}} ({{.workflow}}). Read {{.issue_ref}}.\n\n{{.body}}",
					PoolPrompt: "Pool {{.pool}} is quarantined in {{.ticket}}: {{.error}}",
				},
			},
			"plain": {EscalatePool: "plan"},
		},
	}
}

func TestAttentionSummaryFromChat(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	q := mkTicket(t, c, store.NewTicket{Title: "which branch?", Body: "the body", Labels: []string{attention.QuestionLabel}})
	key := attention.Key(rpc.AttentionQuestion, q.ID)
	require.NoError(t, c.recordAttentionChat(ctx, q.ID, key))
	sess := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Title: "s", Fields: json.RawMessage(`{"agent":"fake","key":"` + key + `"}`)})

	c.recordAttentionSummary(ctx, sess.ID, "  It asks which branch.\n\nRun jobshop question answer.  ")
	got := mustGet(t, c, q.ID)
	assert.Equal(t, "It asks which branch. Run jobshop question answer.", domain.MetaString(got.Meta, domain.MetaDesk, "attention_summary"))
	assert.Equal(t, key, domain.MetaString(got.Meta, domain.MetaDesk, "attention_chat"))
	it := attention.TicketItem(rpc.AttentionQuestion, got)
	assert.Equal(t, "It asks which branch. Run jobshop question answer.", it.Summary)

	linked := strings.Repeat("Context before the link. ", 15) + "\n\n[Ticket](jobshop://ticket/" + q.ID + ") and [Issue](https://github.com/acme/widget/issues/9)."
	c.recordAttentionSummary(ctx, sess.ID, linked)
	got = mustGet(t, c, q.ID)
	it = attention.TicketItem(rpc.AttentionQuestion, got)
	assert.Equal(t, linked, it.Context)
	assert.LessOrEqual(t, len(it.Summary), 240+3)

	// Not an attention chat: nothing is written.
	other := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Title: "s2", Fields: json.RawMessage(`{"agent":"fake","key":"desk:abc"}`)})
	c.recordAttentionSummary(ctx, other.ID, "hello")
	got2 := mustGet(t, c, q.ID)
	assert.Equal(t, got.Revision, got2.Revision)
}

func TestQuestionAnswerGrant(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step := devTask(t, c, "work")
	asker := fakeAgentSession(t, c)
	mustClaim(t, c, step.ID, asker.ID)
	ask := sessScope(asker)
	out, err := c.report(ctx, ask, rpc.ReportParams{State: rpc.ReportWaiting, Question: "which branch?"})
	require.NoError(t, err)
	q := *out.(rpc.ReportResult).Question

	key := attention.Key(rpc.AttentionQuestion, q.ID)
	chat := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "plan", Fields: json.RawMessage(`{"agent":"fake","key":"` + key + `"}`)})
	csc := scope{actor: chat.ID, session: chat.ID, project: "js", pool: "plan"}
	_, err = c.answerQuestion(ctx, csc, rpc.AnswerParams{ID: q.ID, Text: "use main"})
	require.ErrorIs(t, err, rpc.ErrForbidden, "no grant")

	cfg := *c.config()
	cfg.Pools = map[string]config.Pool{
		"dev":  {Project: "js"},
		"plan": {Project: "js", Admin: []string{grantQuestionAnswer}},
	}
	installConfig(t, c, &cfg)
	_, err = c.answerQuestion(ctx, scope{actor: "x", session: chat.ID, project: "other", pool: "plan"}, rpc.AnswerParams{ID: q.ID, Text: "use main"})
	require.ErrorIs(t, err, rpc.ErrForbidden, "other project")

	_, err = c.sessionSend(ctx, scope{admin: true, actor: "desk:alice"}, rpc.SessionSendParams{ID: chat.ID, Text: "tell it main"})
	require.NoError(t, err)
	res, err := c.answerQuestion(ctx, csc, rpc.AnswerParams{ID: q.ID, Text: "use main", From: "@spoof"})
	require.NoError(t, err)
	ar := res.(rpc.AnswerResult)
	require.NotNil(t, ar.Message)
	mf, err := domain.DecodeFields[domain.MessageFields](*ar.Message)
	require.NoError(t, err)
	assert.Equal(t, "desk:alice", mf.From, "the operator, not the session or a spoofed from")

	got := mustGet(t, c, chat.ID)
	f, err := domain.DecodeFields[domain.SessionFields](got)
	require.NoError(t, err)
	require.NotNil(t, f.Follow)
	assert.Equal(t, ar.Message.ID, f.Follow.Message)
	assert.True(t, c.questionChatOpen(ctx, got, f), "following keeps the chat open after the question closed")

	// The asker re-asks during its reaction turn: the question threads
	// into this chat, and the reaction reports the re-ask.
	re, err := c.report(ctx, ask, rpc.ReportParams{State: rpc.ReportWaiting, Question: "main or release?"})
	require.NoError(t, err)
	rq := *re.(rpc.ReportResult).Question
	rqt := mustGet(t, c, rq.ID)
	assert.Equal(t, key, domain.MetaString(rqt.Meta, domain.MetaDesk, "attention_chat"), "re-ask reuses the chat")
	c.answerDelivered(ctx, []domain.Ticket{*ar.Message})
	assert.Contains(t, chatContext(t, c, chat.ID), "re-asked. New question "+rq.ID)
	got = mustGet(t, c, chat.ID)
	f, _ = domain.DecodeFields[domain.SessionFields](got)
	assert.Nil(t, f.Follow)
	assert.True(t, c.questionChatOpen(ctx, got, f), "the open re-ask keeps the chat")

	// Answering the re-ask, then the asker parks: reported as parked, and
	// the chat may close once nobody watches.
	res, err = c.answerQuestion(ctx, csc, rpc.AnswerParams{ID: rq.ID, Text: "release branch"})
	require.NoError(t, err)
	waitFields, err := json.Marshal(map[string]any{
		"wait": &domain.Wait{Reason: "CI on PR 7", Conds: []domain.WaitCond{{Type: domain.WaitRun, Run: step.ID, State: "done"}}},
	})
	require.NoError(t, err)
	_, err = c.store.Update(ctx, "admin", step.ID, store.Update{Fields: waitFields})
	require.NoError(t, err)
	c.answerDelivered(ctx, []domain.Ticket{*res.(rpc.AnswerResult).Message})
	assert.Contains(t, chatContext(t, c, chat.ID), "parked: "+step.ID+" waits on CI on PR 7")
	got = mustGet(t, c, chat.ID)
	f, _ = domain.DecodeFields[domain.SessionFields](got)
	assert.False(t, c.questionChatOpen(ctx, got, f), "settled")
	unwatch := c.super.watch(chat.ID)
	assert.True(t, c.questionChatOpen(ctx, got, f), "a Desk client is attached")
	unwatch()
}

func seedRunEscalation(t *testing.T, c *Controller, wf string) (domain.Ticket, domain.Ticket) {
	t.Helper()
	run := storetest.CreateRun(t, c.store, wf, "work:7", json.RawMessage(`{"vars":{"n":"7"}}`))
	runFields := domain.RunFields{Workflow: wf, Key: "work:7", State: domain.RunNeedsHuman, Vars: map[string]string{"n": "7"}}
	rf, err := json.Marshal(runFields)
	require.NoError(t, err)
	_, err = c.store.Update(t.Context(), "controller", run.ID, store.Update{Fields: rf})
	require.NoError(t, err)
	meta, err := json.Marshal(map[string]any{
		domain.MetaRun: map[string]any{"id": run.ID, "workflow": wf, "escalation": "step-failed"},
		"github":       map[string]any{"repo": "acme/widget", "issue": 7},
	})
	require.NoError(t, err)
	esc := mkTicket(t, c, store.NewTicket{
		Title:  "Escalate run " + run.ID,
		Body:   "Run " + run.ID + " needs a human: a step failed at its retry limit.",
		Pool:   "plan",
		Labels: []string{attention.NeedsHumanLabel},
		Meta:   meta,
	})
	return run, esc
}

func escController(t *testing.T) (*Controller, *config.Config) {
	t.Helper()
	cfg := escConfig()
	dir, err := os.MkdirTemp("", "js-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	c := fixtureController(t, config.Root{Dir: dir}, cfg, defaultClock(), nil)
	c.ctx, c.cancel = context.WithCancel(t.Context())
	c.tracer = noop.NewTracerProvider().Tracer("test")
	c.metrics = testMetrics(t)
	t.Cleanup(func() { c.cancel(); c.wg.Wait() })
	return c, cfg
}

func TestEscalationChatRun(t *testing.T) {
	t.Parallel()
	c, cfg := escController(t)
	ctx := t.Context()
	run, esc := seedRunEscalation(t, c, "work")

	c.ensureEscalationChat(ctx, cfg, esc)
	got := mustGet(t, c, esc.ID)
	e, ok := conversation.EscalationOf(got)
	require.True(t, ok)
	assert.Equal(t, conversation.EscalationPrefix+esc.ID, e.Key)
	assert.Equal(t, "chat", e.Pool)
	sess := chatSessions(t, c, esc.ID)
	require.Len(t, sess, 1)
	assert.Equal(t, sess[0].ID, e.Session)
	assert.Equal(t, "chat", sess[0].Pool)

	msgs := messagesTo(t, c, e.Session)
	require.Len(t, msgs, 1)
	assert.Empty(t, msgs[0].Title)
	first := messageContext(t, msgs[0])
	assert.True(t, strings.HasPrefix(first, fmt.Sprintf("Escalation %s for run %s (work). Read its GitHub issue (`gh issue view 7 --repo acme/widget --comments`).", esc.ID, run.ID)), first)
	assert.Contains(t, first, "needs a human: a step failed at its retry limit")

	// Repeated sweeps over the same store open no second chat and resend nothing.
	c.sweepEscalationChats(ctx, cfg)
	c.sweepEscalationChats(ctx, cfg)
	assert.Len(t, chatSessions(t, c, esc.ID), 1)
	assert.Len(t, messagesTo(t, c, e.Session), 1)

	// Closing the ticket sends one final message, once.
	mustClose(t, c, "admin", esc.ID, "done")
	c.sweepEscalationChats(ctx, cfg)
	c.sweepEscalationChats(ctx, cfg)
	msgs = messagesTo(t, c, e.Session)
	require.Len(t, msgs, 2)
	assert.Contains(t, msgs[1].Title, "escalation "+esc.ID+" closed (done)")
	e, _ = conversation.EscalationOf(mustGet(t, c, esc.ID))
	assert.True(t, e.Final)

	// The chat closes once the final message is out (JOB-238).
	assert.Equal(t, domain.StatusOpen, mustGet(t, c, e.Session).Status)
	c.sweepAttentionChats(ctx, cfg)
	assert.Equal(t, domain.StatusClosed, mustGet(t, c, e.Session).Status)
}

func TestEscalationChatRepair(t *testing.T) {
	t.Parallel()
	c, cfg := escController(t)
	ctx := t.Context()
	_, esc := seedRunEscalation(t, c, "work")

	c.ensureEscalationChat(ctx, cfg, esc)
	e, _ := conversation.EscalationOf(mustGet(t, c, esc.ID))
	// Undo the session record and close the session: as if the controller
	// crashed after recording the key.
	mustClose(t, c, "admin", e.Session, "done")
	_, err := c.updateEscalationMeta(ctx, esc.ID, func(_ domain.Ticket, m *escalationMeta, _ bool) error {
		m.Session = ""
		return nil
	})
	require.NoError(t, err)

	c.sweepEscalationChats(ctx, cfg)
	c.sweepEscalationChats(ctx, cfg)
	e2, _ := conversation.EscalationOf(mustGet(t, c, esc.ID))
	require.NotEmpty(t, e2.Session)
	assert.NotEqual(t, e.Session, e2.Session, "a new session for the same key")
	assert.Len(t, messagesTo(t, c, e2.Session), 1, "the prompt, once")
}

func TestEscalationChatNoConfig(t *testing.T) {
	t.Parallel()
	c, cfg := escController(t)
	ctx := t.Context()
	_, esc := seedRunEscalation(t, c, "plain")
	c.sweepEscalationChats(ctx, cfg)
	_, ok := conversation.EscalationOf(mustGet(t, c, esc.ID))
	assert.False(t, ok)
	assert.Empty(t, chatSessions(t, c, esc.ID))
}

func TestEscalationChatPoolQuarantine(t *testing.T) {
	t.Parallel()
	c, cfg := escController(t)
	ctx := t.Context()
	meta, err := json.Marshal(map[string]any{
		scaleplan.PoolMetaPack: map[string]any{"name": "dev", "quarantine": "spawn: repo /x: no such file"},
	})
	require.NoError(t, err)
	esc := mkTicket(t, c, store.NewTicket{
		Title:  "Pool dev quarantined",
		Pool:   "plan",
		Labels: []string{attention.NeedsHumanLabel},
		Meta:   meta,
	})
	c.sweepEscalationChats(ctx, cfg)
	e, ok := conversation.EscalationOf(mustGet(t, c, esc.ID))
	require.True(t, ok)
	msgs := messagesTo(t, c, e.Session)
	require.Len(t, msgs, 1)
	assert.Equal(t, fmt.Sprintf("Pool dev is quarantined in %s: spawn: repo /x: no such file", esc.ID), messageContext(t, msgs[0]))
	c.sweepEscalationChats(ctx, cfg)
	assert.Len(t, chatSessions(t, c, esc.ID), 1)
}
