package control

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
)

func attentionKinds(t *testing.T, c *Controller) []string {
	t.Helper()
	items, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	out := []string{}
	for _, it := range items {
		out = append(out, it.Kind+" "+it.ID)
	}
	return out
}

// TestAttention: empty when healthy; lists needs-human tickets,
// questions, unescalated needs_human runs and quarantined pools, oldest
// first, with each escalated run or pool once (#185).
func TestAttention(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	// Healthy: a running run and an ordinary ticket are not listed.
	mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "ok", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`)})
	mkTicket(t, c, store.NewTicket{Title: "task"})
	assert.Empty(t, attentionKinds(t, c))

	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "stuck", Project: "js",
		Fields: json.RawMessage(`{"workflow":"work","state":"needs_human"}`), Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`),
	})
	clk.advance(time.Minute)
	bare := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "bare", Fields: json.RawMessage(`{"workflow":"work","state":"needs_human"}`)})
	clk.advance(time.Minute)
	esc := mkTicket(t, c, store.NewTicket{
		Title: "Escalate run " + run.ID, Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7},"run":{"id":"` + run.ID + `","workflow":"work","escalation":"x"}}`),
	})
	clk.advance(time.Minute)
	q := mkTicket(t, c, store.NewTicket{
		Title: "which db?", Labels: []string{questionLabel},
		Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"},"github":{"repo":"acme/widget"}}`),
	})
	clk.advance(time.Minute)
	prop := mkTicket(t, c, store.NewTicket{Title: "Proposed target: x (#9)", Labels: []string{proposedLabel}})
	clk.advance(time.Minute)
	c.poolQuarantined = map[string]string{"dev": "spawn: no such dir", "plan": "spawn: bad agent"}
	poolEsc := mkTicket(t, c, store.NewTicket{
		Title: "Pool dev quarantined", Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"pool":{"name":"dev","quarantine":"spawn: no such dir"}}`),
	})

	got := attentionKinds(t, c)
	// Pool dev has an escalation ticket, so it is listed once, as the
	// ticket; the escalated run likewise. plan (no escalation) is listed
	// as a pool, since the controller started (clock start).
	assert.Equal(t, []string{"pool plan", "run " + bare.ID, "ticket " + esc.ID, "question " + q.ID, "decision " + prop.ID, "ticket " + poolEsc.ID}, got)

	items, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	assert.Equal(t, "acme/widget", items[2].Repo)
	assert.Equal(t, "#7", items[2].Ref)
	assert.Equal(t, "https://github.com/acme/widget/issues/7", items[2].URL)
	assert.Equal(t, "ENG-5", items[3].Ref)
	assert.Equal(t, "https://linear.app/acme/issue/ENG-5", items[3].URL)
}

// TestAttentionSummary: a row's summary is meta.desk.attention_summary
// when set, else the body's first lines, clipped (#607).
func TestAttentionSummary(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	q := mkTicket(t, c, store.NewTicket{Title: "which db?", Body: "\nPostgres or SQLite?\n\nmore context\nand more", Labels: []string{questionLabel}})
	clk.advance(time.Minute)
	d := mkTicket(t, c, store.NewTicket{
		Title: "Proposed target", Body: "long proposal", Labels: []string{proposedLabel},
		Meta: json.RawMessage(`{"desk":{"attention_summary":"Approve v0.5: it closes 3 bugs."}}`),
	})
	clk.advance(time.Minute)
	long := mkTicket(t, c, store.NewTicket{Title: "long", Body: strings.Repeat("é", 300), Labels: []string{needsHumanLabel}})
	items, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	got := map[string]string{}
	for _, it := range items {
		got[it.ID] = it.Summary
	}
	assert.Equal(t, "Postgres or SQLite? more context", got[q.ID])
	assert.Equal(t, "Approve v0.5: it closes 3 bugs.", got[d.ID])
	assert.True(t, strings.HasSuffix(got[long.ID], "..."))
	assert.LessOrEqual(t, len(got[long.ID]), maxSummary+3)
	assert.True(t, utf8.ValidString(got[long.ID]))
}

// TestAttentionSummaryFromChat: an attention chat's first reply becomes
// the item's row summary (#606, #607), keeping meta.desk.attention_chat.
func TestAttentionSummaryFromChat(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	q := mkTicket(t, c, store.NewTicket{Title: "which branch?", Body: "the body", Labels: []string{questionLabel}})
	key := attentionKey("question", q.ID)
	require.NoError(t, c.recordAttentionChat(ctx, q.ID, key))
	sess := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Title: "s", Fields: json.RawMessage(`{"agent":"fake","key":"` + key + `"}`)})

	c.recordAttentionSummary(ctx, sess.ID, "  It asks which branch.\n\nRun jobshop question answer.  ")
	got, err := c.store.Get(ctx, q.ID)
	require.NoError(t, err)
	assert.Equal(t, "It asks which branch. Run jobshop question answer.", metaString(got.Meta, deskMetaPack, "attention_summary"))
	assert.Equal(t, key, metaString(got.Meta, deskMetaPack, "attention_chat"))
	items, err := c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, "It asks which branch. Run jobshop question answer.", items[0].Summary)

	linked := strings.Repeat("Context before the link. ", 15) + "\n\n[Ticket](jobshop://ticket/" + q.ID + ") and [Issue](https://github.com/acme/widget/issues/9)."
	c.recordAttentionSummary(ctx, sess.ID, linked)
	items, err = c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	assert.Equal(t, linked, items[0].Context)
	assert.LessOrEqual(t, len(items[0].Summary), maxSummary+3)
	got, err = c.store.Get(ctx, q.ID)
	require.NoError(t, err)

	// Not an attention chat: nothing is written.
	other := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Title: "s2", Fields: json.RawMessage(`{"agent":"fake","key":"desk:abc"}`)})
	c.recordAttentionSummary(ctx, other.ID, "hello")
	got2, err := c.store.Get(ctx, q.ID)
	require.NoError(t, err)
	assert.Equal(t, got.Revision, got2.Revision)
}

// grantPool gives pool the admin methods grants.
func grantPool(t *testing.T, c *Controller, pool string, grants ...string) {
	t.Helper()
	cfg := *c.config()
	pools := map[string]config.Pool{}
	for k, v := range cfg.Pools {
		pools[k] = v
	}
	p := pools[pool]
	p.Admin = grants
	pools[pool] = p
	cfg.Pools = pools
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
}

// TestQuestionAnswerGrant (JOB-52): a chat pool with question-answer
// answers, recorded as from the operator who wrote to the chat, and then
// follows the asker; a pool without it cannot. A re-ask threads into
// the same chat and the reaction reports it.
func TestQuestionAnswerGrant(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	step := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev"})
	asker := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	_, _, err := c.store.Claim(ctx, step.ID, asker.ID, time.Hour)
	require.NoError(t, err)
	ask := scope{actor: asker.ID, session: asker.ID, project: "js", pool: "dev"}
	out, err := c.report(ctx, ask, rpc.ReportParams{State: rpc.ReportWaiting, Question: "which branch?"})
	require.NoError(t, err)
	q := *out.(rpc.ReportResult).Question

	key := attentionKey(rpc.AttentionQuestion, q.ID)
	chat := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "plan", Fields: json.RawMessage(`{"agent":"fake","key":"` + key + `"}`)})
	csc := scope{actor: chat.ID, session: chat.ID, project: "js", pool: "plan"}
	_, err = c.answerQuestion(ctx, csc, rpc.AnswerParams{ID: q.ID, Text: "use main"})
	require.ErrorIs(t, err, rpc.ErrForbidden, "no grant")

	grantPool(t, c, "plan", grantQuestionAnswer)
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

	got, err := c.store.Get(ctx, chat.ID)
	require.NoError(t, err)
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
	rqt, err := c.store.Get(ctx, rq.ID)
	require.NoError(t, err)
	assert.Equal(t, key, metaString(rqt.Meta, deskMetaPack, "attention_chat"), "re-ask reuses the chat")
	c.answerDelivered(ctx, []domain.Ticket{*ar.Message})
	assert.Contains(t, chatContext(t, c, chat.ID), "re-asked. New question "+rq.ID)
	got, _ = c.store.Get(ctx, chat.ID)
	f, _ = domain.DecodeFields[domain.SessionFields](got)
	assert.Nil(t, f.Follow)
	assert.True(t, c.questionChatOpen(ctx, got, f), "the open re-ask keeps the chat")

	// Answering the re-ask, then the asker parks: reported as parked, and
	// the chat may close once nobody watches.
	res, err = c.answerQuestion(ctx, csc, rpc.AnswerParams{ID: rq.ID, Text: "release branch"})
	require.NoError(t, err)
	_, err = c.waitAdd(ctx, admin, rpc.WaitAddParams{ID: step.ID, Reason: "CI on PR 7", Conds: []domain.WaitCond{{Type: domain.WaitRun, Run: step.ID, State: "done"}}})
	require.NoError(t, err)
	c.answerDelivered(ctx, []domain.Ticket{*res.(rpc.AnswerResult).Message})
	assert.Contains(t, chatContext(t, c, chat.ID), "parked: "+step.ID+" waits on CI on PR 7")
	got, _ = c.store.Get(ctx, chat.ID)
	f, _ = domain.DecodeFields[domain.SessionFields](got)
	assert.False(t, c.questionChatOpen(ctx, got, f), "settled")
	done := c.watch(chat.ID)
	assert.True(t, c.questionChatOpen(ctx, got, f), "a Desk client is attached")
	done()
}

// chatContext is the text of the messages waiting for session id.
func chatContext(t *testing.T, c *Controller, id string) string {
	t.Helper()
	var b strings.Builder
	for _, m := range runnerInbox(t, c, id) {
		f, err := domain.DecodeFields[domain.MessageFields](m)
		require.NoError(t, err)
		b.WriteString(m.Title + "\n" + m.Body + "\n" + f.Context + "\n")
	}
	return b.String()
}

// escYAML has a chat pool and a workflow whose escalation chat goes
// there; plain has no escalate block. escController drops the chat agent
// after loading, so a chat session is a ticket with a socket and no host
// process.
const escYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
  chatagent: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
  chat: {agent: chatagent, type: chat, dir: %[1]q}
workflows:
  work:
    vars: [n]
    issue: n
    repo: acme/widget
    escalate_pool: plan
    escalate:
      chat_pool: chat
      prompt: "Escalation {{.ticket}} for run {{.run}} ({{.workflow}}). Read {{.issue_ref}}.\n\n{{.body}}"
      pool_prompt: "Pool {{.pool}} is quarantined in {{.ticket}}: {{.error}}"
    steps:
      - {id: a, pool: dev, retries: 1, title: "A {{.n}}", prompt: a}
  plain:
    vars: [n]
    escalate_pool: plan
    steps:
      - {id: a, pool: dev, retries: 1, title: "P {{.n}}", prompt: a}
`

// escController builds a controller over dir without serving. Calling it
// again on the same dir is a controller restart over the same database.
func escController(t *testing.T, dir string) *Controller {
	t.Helper()
	root := config.Root{Dir: dir}
	cfg, err := config.Load(root)
	require.NoError(t, err)
	delete(cfg.Agents, "chatagent")
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	live := new(atomic.Pointer[liveConfig])
	live.Store(lc)
	clk := newScanClock(time.Date(2026, 11, 4, 8, 0, 0, 0, time.UTC))
	st, err := sqlite.Open(t.Context(), filepath.Join(dir, "db"), sqlite.Options{Now: clk.now, Prefix: func(p string) string { return p }})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	c := &Controller{
		root: root, live: live, store: st, opt: Options{Clock: clk}, log: slog.New(slog.DiscardHandler),
		sessions: map[string]context.CancelFunc{}, runners: map[string]*runner{},
		drained: map[string]bool{}, poolCrashLog: map[string][]time.Time{}, poolPausedUntil: map[string]time.Time{},
		poolQuarantined: map[string]string{},
	}
	c.ctx = ctx
	c.tracer = noop.NewTracerProvider().Tracer("test")
	m, err := telemetry.NewMetrics()
	require.NoError(t, err)
	c.metrics = m
	t.Cleanup(func() {
		for _, id := range c.liveSessions() {
			c.closeSession(id)
		}
		cancel()
		_ = st.Close()
	})
	return c
}

// liveSessions lists sessions with an open socket.
func (c *Controller) liveSessions() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.sessions))
	for id := range c.sessions {
		out = append(out, id)
	}
	return out
}

func escDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "js") // short: unix socket paths
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), fmt.Appendf(nil, escYAML, dir), 0o600))
	return dir
}

// escalateRunNow starts a run of workflow and fails its only step at the
// retry limit, returning the escalation ticket.
func escalateRunNow(t *testing.T, c *Controller, workflow string) domain.Ticket {
	t.Helper()
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	res, err := c.startRun(ctx, c.config(), admin, rpc.RunStartParams{Workflow: workflow, Vars: map[string]string{"n": "7"}}, nil)
	require.NoError(t, err)
	run := res.(rpc.RunResult)
	_, err = c.closeTicket(ctx, admin, rpc.CloseParams{ID: run.Steps[0].ID, Resolution: "failed"})
	require.NoError(t, err)
	esc, err := c.store.List(ctx, store.Filter{MetaPack: runMetaPack, MetaKey: "id", MetaValue: run.Run.ID})
	require.NoError(t, err)
	require.Len(t, esc, 1)
	return esc[0]
}

// chatSessions lists the sessions keyed escalation:<id>.
func chatSessions(t *testing.T, c *Controller, id string) []domain.Ticket {
	t.Helper()
	all, err := c.store.List(t.Context(), store.Filter{Kind: domain.KindSession})
	require.NoError(t, err)
	var out []domain.Ticket
	for _, s := range all {
		f, err := domain.DecodeFields[domain.SessionFields](s)
		if err == nil && f.Key == escalationKeyPrefix+id {
			out = append(out, s)
		}
	}
	return out
}

// TestEscalationChatRun: a run escalation gets exactly one chat keyed
// escalation:<ticket> whose first message is the pack prompt with vars
// filled, across a controller restart; closing the ticket sends one final
// message.
func TestEscalationChatRun(t *testing.T) {
	t.Parallel()
	dir := escDir(t)
	c := escController(t, dir)
	esc := escalateRunNow(t, c, "work")

	got, err := c.store.Get(t.Context(), esc.ID)
	require.NoError(t, err)
	e, ok := escalationMeta(got)
	require.True(t, ok)
	assert.Equal(t, escalationKeyPrefix+esc.ID, e.Key)
	assert.Equal(t, "chat", e.Pool)
	sess := chatSessions(t, c, esc.ID)
	require.Len(t, sess, 1)
	assert.Equal(t, sess[0].ID, e.Session)
	assert.Equal(t, "chat", sess[0].Pool)

	msgs := messagesTo(t, c, e.Session)
	require.Len(t, msgs, 1)
	// The pack prompt is model-only context, not a visible message.
	assert.Empty(t, msgs[0].Title)
	first := messageContext(t, msgs[0])
	var run struct{ ID string }
	require.NoError(t, jsonField(got.Meta, runMetaPack, &run))
	assert.True(t, strings.HasPrefix(first, fmt.Sprintf("Escalation %s for run %s (work). Read its GitHub issue (`gh issue view 7 --repo acme/widget --comments`).", esc.ID, run.ID)), first)
	assert.Contains(t, first, "needs a human: a step failed at its retry limit", "${body} is the ticket body")

	// Sweeps and a restart over the same database open no second chat
	// and resend nothing.
	c.sweepEscalationChats(t.Context(), c.config())
	c2 := escController(t, dir)
	c2.sweepEscalationChats(t.Context(), c2.config())
	c2.sweepEscalationChats(t.Context(), c2.config())
	assert.Len(t, chatSessions(t, c2, esc.ID), 1)
	assert.Len(t, messagesTo(t, c2, e.Session), 1)

	// Closing the ticket sends one final message, once.
	_, err = c2.closeTicket(t.Context(), scope{admin: true, actor: "admin"}, rpc.CloseParams{ID: esc.ID})
	require.NoError(t, err)
	c2.sweepEscalationChats(t.Context(), c2.config())
	msgs = messagesTo(t, c2, e.Session)
	require.Len(t, msgs, 2)
	assert.Contains(t, msgs[1].Title, "escalation "+esc.ID+" closed (done)")
	got, err = c2.store.Get(t.Context(), esc.ID)
	require.NoError(t, err)
	e, _ = escalationMeta(got)
	assert.True(t, e.Final)
}

// TestEscalationChatRepair: a chat recorded on the ticket but not started
// (a crash between the two writes) is started by the next sweep with the
// prompt, and only once.
func TestEscalationChatRepair(t *testing.T) {
	t.Parallel()
	dir := escDir(t)
	c := escController(t, dir)
	esc := escalateRunNow(t, c, "work")
	got, err := c.store.Get(t.Context(), esc.ID)
	require.NoError(t, err)
	e, _ := escalationMeta(got)
	// Undo the session record, close the session: as if the controller
	// crashed after recording the key.
	_, err = c.closeTicket(t.Context(), scope{admin: true, actor: "admin"}, rpc.CloseParams{ID: e.Session})
	require.NoError(t, err)
	_, err = c.updateEscalationMeta(t.Context(), esc.ID, func(_ domain.Ticket, m *EscalationMeta, _ bool) error {
		m.Session = ""
		return nil
	})
	require.NoError(t, err)

	c2 := escController(t, dir)
	c2.sweepEscalationChats(t.Context(), c2.config())
	c2.sweepEscalationChats(t.Context(), c2.config())
	got, err = c2.store.Get(t.Context(), esc.ID)
	require.NoError(t, err)
	e2, _ := escalationMeta(got)
	require.NotEmpty(t, e2.Session)
	assert.NotEqual(t, e.Session, e2.Session, "a new session for the same key")
	assert.Len(t, messagesTo(t, c2, e2.Session), 1, "the prompt, once")
}

// TestEscalationChatNoConfig: a workflow without escalate (and no
// top-level escalation block) files the ticket only.
func TestEscalationChatNoConfig(t *testing.T) {
	t.Parallel()
	c := escController(t, escDir(t))
	esc := escalateRunNow(t, c, "plain")
	c.sweepEscalationChats(t.Context(), c.config())
	got, err := c.store.Get(t.Context(), esc.ID)
	require.NoError(t, err)
	_, ok := escalationMeta(got)
	assert.False(t, ok)
	assert.Empty(t, chatSessions(t, c, esc.ID))
}

// TestEscalationChatPool: a pool quarantine escalation filed in plan gets
// the chat with the pool prompt of the workflow escalating to plan.
func TestEscalationChatPool(t *testing.T) {
	t.Parallel()
	c := escController(t, escDir(t))
	c.quarantinePool(t.Context(), "dev", "spawn: repo /x: no such file")
	esc, err := c.store.List(t.Context(), store.Filter{MetaPack: poolMetaPack, MetaKey: "name", MetaValue: "dev"})
	require.NoError(t, err)
	require.Len(t, esc, 1)
	got, err := c.store.Get(t.Context(), esc[0].ID)
	require.NoError(t, err)
	e, ok := escalationMeta(got)
	require.True(t, ok)
	msgs := messagesTo(t, c, e.Session)
	require.Len(t, msgs, 1)
	assert.Equal(t, fmt.Sprintf("Pool dev is quarantined in %s: spawn: repo /x: no such file", esc[0].ID), messageContext(t, msgs[0]))
	c.quarantinePool(t.Context(), "dev", "again")
	c.sweepEscalationChats(t.Context(), c.config())
	assert.Len(t, chatSessions(t, c, esc[0].ID), 1)
}

// messageContext is the model-only context of a message ticket.
func messageContext(t *testing.T, m domain.Ticket) string {
	t.Helper()
	f, err := domain.DecodeFields[domain.MessageFields](m)
	require.NoError(t, err)
	return f.Context
}

// jsonField decodes meta[pack] into v.
func jsonField(meta []byte, pack string, v any) error {
	raw, ok := metaMap(meta)[pack]
	if !ok {
		return fmt.Errorf("no %s", pack)
	}
	return json.Unmarshal(raw, v)
}
