package service_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/service"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func metaString(meta []byte, pack, key string) string {
	raw, ok := domain.MetaMap(meta)[pack]
	if !ok {
		return ""
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func messagesTo(t *testing.T, st store.Store, sessionID string) []domain.Ticket {
	t.Helper()
	all, err := st.List(t.Context(), store.Filter{Kind: domain.KindMessage})
	require.NoError(t, err)
	var out []domain.Ticket
	for _, m := range all {
		f, err := domain.DecodeFields[domain.MessageFields](m)
		if err == nil && f.To == sessionID {
			out = append(out, m)
		}
	}
	return out
}

func messageContext(t *testing.T, m domain.Ticket) string {
	t.Helper()
	f, err := domain.DecodeFields[domain.MessageFields](m)
	require.NoError(t, err)
	return f.Context
}

func chatContext(t *testing.T, st store.Store, sessionID string) string {
	t.Helper()
	var b strings.Builder
	for _, m := range messagesTo(t, st, sessionID) {
		if m.Status == domain.StatusClosed {
			continue
		}
		f, err := domain.DecodeFields[domain.MessageFields](m)
		require.NoError(t, err)
		b.WriteString(m.Title + "\n" + m.Body + "\n" + f.Context + "\n")
	}
	return b.String()
}

func chatSessions(t *testing.T, st store.Store, escID string) []domain.Ticket {
	t.Helper()
	all, err := st.List(t.Context(), store.Filter{Kind: domain.KindSession})
	require.NoError(t, err)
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
		Agents:         map[string]config.Agent{"fake": {Command: "/bin/false"}, "chatagent": {Command: "/bin/false"}},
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
	h := newConvHarness(t)
	ctx := t.Context()
	q := storetest.CreateTicket(t, h.st, store.NewTicket{Title: "which branch?", Body: "the body", Labels: []string{attention.QuestionLabel}})
	key := attention.Key(rpc.AttentionQuestion, q.ID)
	require.NoError(t, h.svc.RecordAttentionChat(ctx, q.ID, key))
	sess := storetest.CreateTicket(t, h.st, store.NewTicket{Kind: domain.KindSession, Title: "s", Fields: json.RawMessage(`{"agent":"fake","key":"` + key + `"}`)})

	h.svc.RecordAttentionSummary(ctx, sess.ID, "  It asks which branch.\n\nRun jobshop question answer.  ")
	got := storetest.Get(t, h.st, q.ID)
	assert.Equal(t, "It asks which branch. Run jobshop question answer.", metaString(got.Meta, domain.MetaDesk, "attention_summary"))
	assert.Equal(t, key, metaString(got.Meta, domain.MetaDesk, "attention_chat"))
	it := attention.TicketItem(rpc.AttentionQuestion, got)
	assert.Equal(t, "It asks which branch. Run jobshop question answer.", it.Summary)

	linked := strings.Repeat("Context before the link. ", 15) + "\n\n[Ticket](jobshop://ticket/" + q.ID + ") and [Issue](https://github.com/acme/widget/issues/9)."
	h.svc.RecordAttentionSummary(ctx, sess.ID, linked)
	got = storetest.Get(t, h.st, q.ID)
	it = attention.TicketItem(rpc.AttentionQuestion, got)
	assert.Equal(t, linked, it.Context)
	assert.LessOrEqual(t, len(it.Summary), attention.MaxSummary+3)

	// Not an attention chat: nothing is written.
	other := storetest.CreateTicket(t, h.st, store.NewTicket{Kind: domain.KindSession, Title: "s2", Fields: json.RawMessage(`{"agent":"fake","key":"desk:abc"}`)})
	h.svc.RecordAttentionSummary(ctx, other.ID, "hello")
	got2 := storetest.Get(t, h.st, q.ID)
	assert.Equal(t, got.Revision, got2.Revision)
}

func TestQuestionAnswerGrant(t *testing.T) {
	t.Parallel()
	h := newConvHarness(t)
	h.cfg.Pools["plan"] = config.Pool{Project: "js"}
	ctx := t.Context()
	step := storetest.CreateTicket(t, h.st, store.NewTicket{Title: "work", Pool: "dev"})
	asker := storetest.CreateSession(t, h.st, "dev")
	_, h.claims[asker.ID] = storetest.Claim(t, h.st, step.ID, asker.ID)
	ask := rpc.Whoami{Actor: asker.ID, Session: asker.ID, Project: "js", Pool: "dev"}
	out, err := h.svc.Report(ctx, ask, rpc.ReportParams{State: rpc.ReportWaiting, Question: "which branch?"})
	require.NoError(t, err)
	q := *out.(rpc.ReportResult).Question

	key := attention.Key(rpc.AttentionQuestion, q.ID)
	chat := storetest.CreateTicket(t, h.st, store.NewTicket{Kind: domain.KindSession, Pool: "plan", Fields: json.RawMessage(`{"agent":"fake","key":"` + key + `"}`)})
	csc := rpc.Whoami{Actor: chat.ID, Session: chat.ID, Project: "js", Pool: "plan"}
	_, err = h.svc.AnswerQuestion(ctx, csc, rpc.AnswerParams{ID: q.ID, Text: "use main"})
	require.ErrorIs(t, err, rpc.ErrForbidden, "no grant")

	h.cfg.Pools["plan"] = config.Pool{Project: "js", Admin: []string{service.GrantQuestionAnswer}}
	_, err = h.svc.AnswerQuestion(ctx, rpc.Whoami{Actor: "x", Session: chat.ID, Project: "other", Pool: "plan"}, rpc.AnswerParams{ID: q.ID, Text: "use main"})
	require.ErrorIs(t, err, rpc.ErrForbidden, "other project")

	_, err = h.svc.SessionSend(ctx, rpc.Whoami{Admin: true, Actor: "desk:alice"}, rpc.SessionSendParams{ID: chat.ID, Text: "tell it main"})
	require.NoError(t, err)
	res, err := h.svc.AnswerQuestion(ctx, csc, rpc.AnswerParams{ID: q.ID, Text: "use main", From: "@spoof"})
	require.NoError(t, err)
	ar := res.(rpc.AnswerResult)
	require.NotNil(t, ar.Message)
	mf, err := domain.DecodeFields[domain.MessageFields](*ar.Message)
	require.NoError(t, err)
	assert.Equal(t, "desk:alice", mf.From, "the operator, not the session or a spoofed from")

	got := storetest.Get(t, h.st, chat.ID)
	f, err := domain.DecodeFields[domain.SessionFields](got)
	require.NoError(t, err)
	require.NotNil(t, f.Follow)
	assert.Equal(t, ar.Message.ID, f.Follow.Message)
	assert.True(t, h.svc.QuestionChatOpen(ctx, got, f), "following keeps the chat open after the question closed")

	// The asker re-asks during its reaction turn: the question threads
	// into this chat, and the reaction reports the re-ask.
	re, err := h.svc.Report(ctx, ask, rpc.ReportParams{State: rpc.ReportWaiting, Question: "main or release?"})
	require.NoError(t, err)
	rq := *re.(rpc.ReportResult).Question
	rqt := storetest.Get(t, h.st, rq.ID)
	assert.Equal(t, key, metaString(rqt.Meta, domain.MetaDesk, "attention_chat"), "re-ask reuses the chat")
	h.svc.AnswerDelivered(ctx, []domain.Ticket{*ar.Message})
	assert.Contains(t, chatContext(t, h.st, chat.ID), "re-asked. New question "+rq.ID)
	got = storetest.Get(t, h.st, chat.ID)
	f, _ = domain.DecodeFields[domain.SessionFields](got)
	assert.Nil(t, f.Follow)
	assert.True(t, h.svc.QuestionChatOpen(ctx, got, f), "the open re-ask keeps the chat")

	// Answering the re-ask, then the asker parks: reported as parked, and
	// the chat may close once nobody watches.
	res, err = h.svc.AnswerQuestion(ctx, csc, rpc.AnswerParams{ID: rq.ID, Text: "release branch"})
	require.NoError(t, err)
	waitFields, err := json.Marshal(map[string]any{
		"wait": &domain.Wait{Reason: "CI on PR 7", Conds: []domain.WaitCond{{Type: domain.WaitRun, Run: step.ID, State: "done"}}},
	})
	require.NoError(t, err)
	_, err = h.st.Update(ctx, "admin", step.ID, store.Update{Fields: waitFields})
	require.NoError(t, err)
	h.svc.AnswerDelivered(ctx, []domain.Ticket{*res.(rpc.AnswerResult).Message})
	assert.Contains(t, chatContext(t, h.st, chat.ID), "parked: "+step.ID+" waits on CI on PR 7")
	got = storetest.Get(t, h.st, chat.ID)
	f, _ = domain.DecodeFields[domain.SessionFields](got)
	assert.False(t, h.svc.QuestionChatOpen(ctx, got, f), "settled")
	h.watched[chat.ID] = true
	assert.True(t, h.svc.QuestionChatOpen(ctx, got, f), "a Desk client is attached")
	h.watched[chat.ID] = false
}

func seedRunEscalation(t *testing.T, h *convHarness, wf string) (domain.Ticket, domain.Ticket) {
	t.Helper()
	run := storetest.CreateRun(t, h.st, wf, "work:7", json.RawMessage(`{"vars":{"n":"7"}}`))
	runFields := domain.RunFields{Workflow: wf, Key: "work:7", State: domain.RunNeedsHuman, Vars: map[string]string{"n": "7"}}
	rf, err := json.Marshal(runFields)
	require.NoError(t, err)
	_, err = h.st.Update(t.Context(), "controller", run.ID, store.Update{Fields: rf})
	require.NoError(t, err)
	meta, err := json.Marshal(map[string]any{
		domain.MetaRun: map[string]any{"id": run.ID, "workflow": wf, "escalation": "step-failed"},
		"github":       map[string]any{"repo": "acme/widget", "issue": 7},
	})
	require.NoError(t, err)
	esc := storetest.CreateTicket(t, h.st, store.NewTicket{
		Title:  "Escalate run " + run.ID,
		Body:   "Run " + run.ID + " needs a human: a step failed at its retry limit.",
		Pool:   "plan",
		Labels: []string{attention.NeedsHumanLabel},
		Meta:   meta,
	})
	return run, esc
}

func TestEscalationChatRun(t *testing.T) {
	t.Parallel()
	h := newConvHarness(t)
	h.cfg = escConfig()
	ctx := t.Context()
	run, esc := seedRunEscalation(t, h, "work")

	h.svc.EnsureEscalationChat(ctx, h.cfg, esc)
	got := storetest.Get(t, h.st, esc.ID)
	e, ok := conversation.EscalationOf(got)
	require.True(t, ok)
	assert.Equal(t, conversation.EscalationPrefix+esc.ID, e.Key)
	assert.Equal(t, "chat", e.Pool)
	sess := chatSessions(t, h.st, esc.ID)
	require.Len(t, sess, 1)
	assert.Equal(t, sess[0].ID, e.Session)
	assert.Equal(t, "chat", sess[0].Pool)

	msgs := messagesTo(t, h.st, e.Session)
	require.Len(t, msgs, 1)
	assert.Empty(t, msgs[0].Title)
	first := messageContext(t, msgs[0])
	assert.True(t, strings.HasPrefix(first, fmt.Sprintf("Escalation %s for run %s (work). Read its GitHub issue (`gh issue view 7 --repo acme/widget --comments`).", esc.ID, run.ID)), first)
	assert.Contains(t, first, "needs a human: a step failed at its retry limit")

	// Repeated sweeps over the same store open no second chat and resend nothing.
	h.svc.SweepEscalationChats(ctx, h.cfg)
	h.svc.SweepEscalationChats(ctx, h.cfg)
	assert.Len(t, chatSessions(t, h.st, esc.ID), 1)
	assert.Len(t, messagesTo(t, h.st, e.Session), 1)

	// Closing the ticket sends one final message, once.
	_, err := store.Close(ctx, h.st, "admin", esc.ID, nil, "done")
	require.NoError(t, err)
	h.svc.SweepEscalationChats(ctx, h.cfg)
	h.svc.SweepEscalationChats(ctx, h.cfg)
	msgs = messagesTo(t, h.st, e.Session)
	require.Len(t, msgs, 2)
	assert.Contains(t, msgs[1].Title, "escalation "+esc.ID+" closed (done)")
	e, _ = conversation.EscalationOf(storetest.Get(t, h.st, esc.ID))
	assert.True(t, e.Final)
}

func TestEscalationChatRepair(t *testing.T) {
	t.Parallel()
	h := newConvHarness(t)
	h.cfg = escConfig()
	ctx := t.Context()
	_, esc := seedRunEscalation(t, h, "work")

	h.svc.EnsureEscalationChat(ctx, h.cfg, esc)
	e, _ := conversation.EscalationOf(storetest.Get(t, h.st, esc.ID))
	// Undo the session record and close the session: as if the controller
	// crashed after recording the key.
	_, err := store.Close(ctx, h.st, "admin", e.Session, nil, "done")
	require.NoError(t, err)
	_, err = h.svc.UpdateEscalationMeta(ctx, esc.ID, func(_ domain.Ticket, m *service.EscalationMeta, _ bool) error {
		m.Session = ""
		return nil
	})
	require.NoError(t, err)

	h.svc.SweepEscalationChats(ctx, h.cfg)
	h.svc.SweepEscalationChats(ctx, h.cfg)
	e2, _ := conversation.EscalationOf(storetest.Get(t, h.st, esc.ID))
	require.NotEmpty(t, e2.Session)
	assert.NotEqual(t, e.Session, e2.Session, "a new session for the same key")
	assert.Len(t, messagesTo(t, h.st, e2.Session), 1, "the prompt, once")
}

func TestEscalationChatNoConfig(t *testing.T) {
	t.Parallel()
	h := newConvHarness(t)
	h.cfg = escConfig()
	ctx := t.Context()
	_, esc := seedRunEscalation(t, h, "plain")
	h.svc.SweepEscalationChats(ctx, h.cfg)
	_, ok := conversation.EscalationOf(storetest.Get(t, h.st, esc.ID))
	assert.False(t, ok)
	assert.Empty(t, chatSessions(t, h.st, esc.ID))
}

func TestEscalationChatPool(t *testing.T) {
	t.Parallel()
	h := newConvHarness(t)
	h.cfg = escConfig()
	ctx := t.Context()
	meta, err := json.Marshal(map[string]any{
		scaleplan.PoolMetaPack: map[string]any{"name": "dev", "quarantine": "spawn: repo /x: no such file"},
	})
	require.NoError(t, err)
	esc := storetest.CreateTicket(t, h.st, store.NewTicket{
		Title:  "Pool dev quarantined",
		Pool:   "plan",
		Labels: []string{attention.NeedsHumanLabel},
		Meta:   meta,
	})
	h.svc.SweepEscalationChats(ctx, h.cfg)
	e, ok := conversation.EscalationOf(storetest.Get(t, h.st, esc.ID))
	require.True(t, ok)
	msgs := messagesTo(t, h.st, e.Session)
	require.Len(t, msgs, 1)
	assert.Equal(t, fmt.Sprintf("Pool dev is quarantined in %s: spawn: repo /x: no such file", esc.ID), messageContext(t, msgs[0]))
	h.svc.SweepEscalationChats(ctx, h.cfg)
	assert.Len(t, chatSessions(t, h.st, esc.ID), 1)
}
