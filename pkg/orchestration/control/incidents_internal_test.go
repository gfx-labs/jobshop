package control

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupLogs(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	recs := []logRecord{
		{At: t0, Level: slog.LevelWarn, Msg: "crash release", Attrs: map[string]string{"ticket": "a"}},
		{At: t0.Add(time.Minute), Level: slog.LevelError, Msg: "close session ticket"},
		{At: t0.Add(2 * time.Minute), Level: slog.LevelWarn, Msg: "crash release", Attrs: map[string]string{"ticket": "b"}},
		{At: t0.Add(3 * time.Minute), Level: slog.LevelError, Msg: "crash release"},
	}
	g := groupLogs(recs)
	require.Len(t, g, 3)
	require.Equal(t, "WARN", g[0].Level)
	require.Equal(t, "crash release", g[0].Message)
	require.Equal(t, 2, g[0].Count)
	require.Equal(t, t0, g[0].First)
	require.Equal(t, t0.Add(2*time.Minute), g[0].Last)
	require.Equal(t, "b", g[0].Sample["ticket"])
	// Ties order by most recent last.
	require.Equal(t, "ERROR", g[1].Level)
	require.Equal(t, "crash release", g[1].Message)
	require.Equal(t, "close session ticket", g[2].Message)
	require.Empty(t, groupLogs(nil))
}

func TestIncidentLogSince(t *testing.T) {
	t.Parallel()
	il := &incidentLog{}
	log := slog.New(incidentHandler{Handler: slog.DiscardHandler, log: il}).With("pool", "dev")
	t0 := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	for i, lvl := range []slog.Level{slog.LevelInfo, slog.LevelWarn, slog.LevelError, slog.LevelWarn} {
		r := slog.NewRecord(t0.Add(time.Duration(i)*time.Hour), lvl, "m", 0)
		r.AddAttrs(slog.Int("i", i))
		require.NoError(t, log.Handler().Handle(context.Background(), r))
	}
	all := il.since(time.Time{})
	require.Len(t, all, 3, "info is not kept")
	require.Equal(t, "dev", all[0].Attrs["pool"])
	require.Equal(t, "1", all[0].Attrs["i"])
	got := il.since(t0.Add(2 * time.Hour))
	require.Len(t, got, 2, "boundary is inclusive")
	require.Equal(t, "2", got[0].Attrs["i"])
	require.Empty(t, il.since(t0.Add(4*time.Hour)))
}

func TestIncidentLogCap(t *testing.T) {
	t.Parallel()
	il := &incidentLog{}
	t0 := time.Now()
	for i := range incidentCap + 10 {
		il.add(logRecord{At: t0.Add(time.Duration(i)), Msg: "m"})
	}
	all := il.since(time.Time{})
	require.Len(t, all, incidentCap)
	require.Equal(t, t0.Add(10), all[0].At)
}

func TestReportQuestionAnswer(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	res, err := c.startRun(ctx, c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "work", Vars: map[string]string{"n": "1"}, Key: "w1"}, nil)
	require.NoError(t, err)
	step := res.(rpc.RunResult).Steps[0]
	sess := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	_, _, err = c.store.Claim(ctx, step.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	sc := scope{actor: sess.ID, session: sess.ID, project: "js", pool: "dev"}
	admin := scope{admin: true, actor: "admin"}

	_, err = c.report(ctx, sc, rpc.ReportParams{State: "stuck"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// blocked labels the ticket; any other state clears the label.
	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportBlocked, Note: "needs #12"})
	require.NoError(t, err)
	got, err := c.store.Get(ctx, step.ID)
	require.NoError(t, err)
	assert.Contains(t, got.Labels, blockedLabel)
	rm, ok := reportOf(got)
	require.True(t, ok)
	assert.Equal(t, "needs #12", rm.Note)
	assert.Contains(t, string(got.Meta), `"github"`, "other packs are kept")
	ls, err := c.list(ctx, admin, rpc.ListParams{Report: rpc.ReportBlocked})
	require.NoError(t, err)
	assert.Len(t, ls.([]domain.Ticket), 1)

	// A waiting report with a question files a needs-human question.
	out, err := c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Note: "base?", Question: "Which base branch?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	require.NotNil(t, q)
	assert.Equal(t, domain.KindMessage, q.Kind)
	assert.Contains(t, q.Labels, needsHumanLabel)
	qm, ok := questionOf(*q)
	require.True(t, ok)
	assert.Equal(t, step.ID, qm.Ticket)
	assert.Equal(t, sess.ID, qm.Session)
	// With no context from the asker (an older CLI) the controller's links
	// still make one (JOB-101).
	assert.Contains(t, qm.Context, "- Ticket: "+step.ID)
	assert.Contains(t, qm.Context, "report blocked: needs #12")
	got, _ = c.store.Get(ctx, step.ID)
	assert.NotContains(t, got.Labels, blockedLabel)
	assert.Empty(t, runnerInbox(t, c, sess.ID), "the question is not delivered to any session")

	// Waiting on an open question is not an idle step or silent session;
	// the question shows up as needs_human instead.
	clk.advance(3 * time.Hour)
	keys := findingKeys(t, c)
	assert.Contains(t, keys, "scan:needs_human:"+q.ID)
	assert.NotContains(t, keys, "scan:step_idle:"+step.ID)
	assert.NotContains(t, keys, "scan:session_silent:"+sess.ID)

	// The open question is an attention item of kind question (#185).
	items, err := c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	var qi *rpc.AttentionItem
	for i := range items {
		if items[i].ID == q.ID {
			qi = &items[i]
		}
	}
	require.NotNil(t, qi, "question listed in attention")
	assert.Equal(t, rpc.AttentionQuestion, qi.Kind)

	_, err = c.answerQuestion(ctx, sc, rpc.AnswerParams{ID: q.ID, Text: "main"})
	require.Error(t, err, "sessions cannot answer")
	ans, err := c.answerQuestion(ctx, admin, rpc.AnswerParams{ID: q.ID, Text: "use main", From: "@op"})
	require.NoError(t, err)
	ar := ans.(rpc.AnswerResult)
	assert.Equal(t, resolutionAnswered, ar.Question.Resolution)
	require.NotNil(t, ar.Message)
	mf, err := domain.DecodeFields[domain.MessageFields](*ar.Message)
	require.NoError(t, err)
	assert.Equal(t, domain.MessageFields{To: sess.ID, From: "@op"}, mf)
	assert.Equal(t, "use main", ar.Message.Body)
	inbox := runnerInbox(t, c, sess.ID)
	require.Len(t, inbox, 1)
	assert.Equal(t, ar.Message.ID, inbox[0].ID)
	got, _ = c.store.Get(ctx, step.ID)
	rm, _ = reportOf(got)
	assert.Equal(t, rpc.ReportProgress, rm.State)
	cs, err := store.Comments(ctx, c.store, step.ID)
	require.NoError(t, err)
	assert.Contains(t, cs[len(cs)-1].Body, "use main")
	_, err = c.answerQuestion(ctx, admin, rpc.AnswerParams{ID: q.ID, Text: "again"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// Context and options need a question; at most five options, each
	// with a one-line title (JOB-101).
	six := make([]domain.QuestionOption, 6)
	for i := range six {
		six[i].Title = "o"
	}
	for _, bad := range []rpc.ReportParams{
		{State: rpc.ReportWaiting, Context: "a\nb"},
		{State: rpc.ReportWaiting, Options: []domain.QuestionOption{{Title: "a"}}},
		{State: rpc.ReportWaiting, Question: "q", Options: six},
		{State: rpc.ReportWaiting, Question: "q", Options: []domain.QuestionOption{{Title: " "}}},
		{State: rpc.ReportWaiting, Question: "q", Options: []domain.QuestionOption{{Title: "two\nlines"}}},
	} {
		_, err = c.report(ctx, sc, bad)
		require.ErrorIs(t, err, domain.ErrInvalid, "%+v", bad)
	}
	// waiting --until hands the ticket back deferred.
	until := clk.now().Add(2 * time.Hour)
	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportReady, Until: &until})
	require.ErrorIs(t, err, domain.ErrInvalid, "until is only for waiting")
	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Note: "CI", Until: &until})
	require.NoError(t, err)
	got, _ = c.store.Get(ctx, step.ID)
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.Equal(until))
}

// runnerInbox is the inbox a session runner for id would read.
func runnerInbox(t *testing.T, c *Controller, id string) []domain.Ticket {
	t.Helper()
	r := &runner{c: c, id: id, pool: "dev"}
	return r.inbox(t.Context(), false)
}
