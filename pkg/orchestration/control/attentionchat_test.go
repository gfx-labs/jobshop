package control_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// prestartRoot is poolRoot with an operator chat pool and
// attention.prestart_max 1.
func prestartRoot(t *testing.T) (config.Root, func() func()) {
	root, start := poolRoot(t, "1m")
	b, err := os.ReadFile(filepath.Join(root.Dir, config.FileName))
	require.NoError(t, err)
	cfg := string(b) + "  operator:\n    project: js\n    agent: fake\n    type: chat\n    max_sessions: 3\n    dir: " + root.Dir + "\nattention:\n  prestart_max: 1\n"
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	return root, start
}

func attentionSessions(t *testing.T, admin *rpc.Client) map[string]domain.Ticket {
	t.Helper()
	var all []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindSession}, &all))
	out := map[string]domain.Ticket{}
	for _, s := range all {
		f, err := domain.DecodeFields[domain.SessionFields](s)
		require.NoError(t, err)
		if strings.HasPrefix(f.Key, "attention:") {
			out[f.Key] = s
		}
	}
	return out
}

// TestAttentionPrestart (#606): an item entering attention gets one
// pre-started, read-only chat with the context prompt, up to
// prestart_max; a click attaches without a new turn; an item past the
// cap starts on click; a human message lifts read-only; resolving the
// item closes its chat.
func TestAttentionPrestart(t *testing.T) {
	root, start := prestartRoot(t)
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	ctx := t.Context()
	pass(t, root.Dir, 1)

	var q1, q2 domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "which branch?", Labels: []string{"question"}}, &q1))
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "which tag?", Labels: []string{"question"}}, &q2))
	k1, k2 := "attention:question:"+q1.ID, "attention:question:"+q2.ID

	pass(t, root.Dir, 1)
	sess := attentionSessions(t, admin)
	require.Len(t, sess, 1, "prestart_max 1")
	s1, ok := sess[k1]
	require.True(t, ok, "the oldest item first")
	f, err := domain.DecodeFields[domain.SessionFields](s1)
	require.NoError(t, err)
	assert.True(t, f.Prestart)
	assert.True(t, f.ReadOnly)
	assert.Equal(t, "operator", s1.Pool)
	assert.Equal(t, k1, metaDesk(t, getTicket(t, admin, q1.ID).Ticket))
	passEventually(t, root.Dir, func() bool {
		return strings.Contains(promptsFile(t, root), "Desk attention item: question "+q1.ID)
	}, "the first turn gets the context prompt")
	assert.Contains(t, promptsFile(t, root), "never a bare option number or letter", "a question chat relays clear answer text")

	// Another pass starts nothing new.
	pass(t, root.Dir, 2)
	assert.Len(t, attentionSessions(t, admin), 1)
	assert.Equal(t, 1, strings.Count(promptsFile(t, root), "Desk attention item:"))

	// A read-only session cannot write through its socket.
	sock := dial(t, filepath.Join(root.SessionDir(s1.ID), "cli.sock"))
	err = sock.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "x"}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden)
	require.NoError(t, sock.Call(ctx, rpc.MethodTicketShow, rpc.IDParams{ID: q1.ID}, &rpc.ShowResult{}))

	// A click attaches: same session, nothing sent.
	var res rpc.AttentionChatResult
	require.NoError(t, admin.Call(ctx, rpc.MethodAttentionChat, rpc.AttentionChatParams{Kind: rpc.AttentionQuestion, ID: q1.ID}, &res))
	assert.Equal(t, rpc.AttentionChatResult{Kind: "question", ID: q1.ID, Key: k1, Session: s1.ID, Pool: "operator"}, res)
	pass(t, root.Dir, 1)
	assert.Equal(t, 1, strings.Count(promptsFile(t, root), "Desk attention item:"), "no new turn on click")

	// Past the cap, the click starts the chat.
	require.NoError(t, admin.Call(ctx, rpc.MethodAttentionChat, rpc.AttentionChatParams{Kind: rpc.AttentionQuestion, ID: q2.ID}, &res))
	assert.True(t, res.Started)
	assert.Equal(t, k2, res.Key)
	s2 := attentionSessions(t, admin)[k2]
	f2, err := domain.DecodeFields[domain.SessionFields](s2)
	require.NoError(t, err)
	assert.False(t, f2.Prestart, "started on click")

	// A human message lifts read-only.
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{ID: s1.ID, Text: "go ahead"}, &rpc.SessionSendResult{}))
	f, err = domain.DecodeFields[domain.SessionFields](getTicket(t, admin, s1.ID).Ticket)
	require.NoError(t, err)
	assert.False(t, f.ReadOnly)
	var made domain.Ticket
	require.NoError(t, sock.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "follow-up"}, &made))

	// Resolving the item closes its chat once nothing keeps it (JOB-52).
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: q1.ID}, nil))
	pass(t, root.Dir, 1)
	assert.Equal(t, domain.StatusClosed, getTicket(t, admin, s1.ID).Ticket.Status)
	assert.Equal(t, domain.StatusOpen, getTicket(t, admin, s2.ID).Ticket.Status)
}

func metaDesk(t *testing.T, tk domain.Ticket) string {
	t.Helper()
	var m struct {
		Desk struct {
			AttentionChat string `json:"attention_chat"`
		} `json:"desk"`
	}
	if len(tk.Meta) > 0 {
		require.NoError(t, json.Unmarshal(tk.Meta, &m))
	}
	return m.Desk.AttentionChat
}

// escChatRoot writes a config with a pack whose workflow pr escalates to
// pool ops. chat is the escalate.chat_pool line ("" for none).
func escChatRoot(t *testing.T, chat string) (config.Root, func() func()) {
	root, start := poolRoot(t, "1m")
	pack := filepath.Join(root.Dir, "pk")
	require.NoError(t, os.MkdirAll(filepath.Join(pack, "prompts"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(pack, "prompts", "esc.md"), []byte("ESC-RUN {{.ticket}} run {{.run}} wf {{.workflow}} step {{.step}} held {{.held}} ({{.held_title}}) cause {{.cause}}: {{.reason}} site {{.site}}; read {{.issue_ref}}.\n{{.body}}\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(pack, "prompts", "hold.md"), []byte("ESC-HOLD {{.ticket}} ({{.title}}) cause {{.cause}} held {{.held}} ({{.held_title}}) worker {{.worker}} site {{.site}}: {{.reason}}\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(pack, "prompts", "pool.md"), []byte("ESC-POOL {{.ticket}} pool {{.pool}} site {{.site}}: {{.quarantine}}\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, packpkg.CUEFileName), fmt.Appendf(nil, `packs: pk: {
  path: "pk"
  prefix: ""
  vars: {site: "acme"}
  workflows: pr: {
    vars: ["issue"]
    issue: "issue"
    repo: "acme/widget"
    escalate_pool: "ops"
%s
    steps: [{id: "implement", pool: "dev", retries: 1, prompt: "Implement #{{.issue}}", title: "Implement #{{.issue}}"}]
  }
}
`, chat), 0o600))
	missing := filepath.Join(root.Dir, "no-such-repo")
	cfg := fmt.Sprintf(`pack: pack.cue
projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
hooks:
  - on: action
    command: 'echo "{\"decision\":\"ask_human\",\"reason\":\"merges need a person\"}"'
pools:
  dev: {project: js, agent: fake, max_sessions: 0, dir: %q}
  ops: {project: js, agent: fake, max_sessions: 0, dir: %q}
  bad: {project: js, agent: fake, max_sessions: 1, idle_timeout: 1m, repo: %q}
  escalations: {project: js, agent: fake, type: chat, dir: %q, admin: [ticket-release]}
`, os.Args[0], root.Dir, root.Dir, missing, root.Dir)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	return root, start
}

const escChatBlock = `    escalate: {
      chat_pool: "escalations"
      prompt_file: "prompts/esc.md"
      pool_prompt_file: "prompts/pool.md"
      hold_prompt_file: "prompts/hold.md"
    }`

func chatSessions(t *testing.T, admin *rpc.Client) []domain.Ticket {
	t.Helper()
	var all []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindSession}, &all))
	var out []domain.Ticket
	for _, s := range all {
		if s.Pool == "escalations" {
			out = append(out, s)
		}
	}
	return out
}

func promptsFile(t *testing.T, root config.Root) string {
	t.Helper()
	b, _ := os.ReadFile(filepath.Join(root.Dir, "prompts"))
	return string(b)
}

func metaEsc(t *testing.T, tk domain.Ticket) map[string]any {
	t.Helper()
	var m map[string]map[string]any
	require.NoError(t, json.Unmarshal(tk.Meta, &m))
	return m["escalation"]
}

// TestEscalationChat (#379): a run escalation starts exactly one chat
// session keyed escalation:<ticket> whose first message is the pack's
// prompt with vars filled, also across a controller restart, and closing
// the ticket sends one final message.
func TestEscalationChat(t *testing.T) {
	root, start := escChatRoot(t, escChatBlock)
	stop := start()
	admin := dial(t, root.AdminSocket())
	ctx := t.Context()

	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "7"}})
	closeStep(t, admin, r.Steps[0].ID, "failed")
	esc := escalations(t, admin, r.Run.ID)
	require.Len(t, esc, 1)
	id := esc[0].ID
	key := "escalation:" + id

	tk := getTicket(t, admin, id).Ticket
	m := metaEsc(t, tk)
	require.NotNil(t, m, "meta.escalation is recorded")
	assert.Equal(t, key, m["key"])
	assert.NotEmpty(t, m["session"])
	assert.Equal(t, "escalations", m["pool"])
	sessions := chatSessions(t, admin)
	require.Len(t, sessions, 1)
	assert.Equal(t, m["session"], sessions[0].ID)
	f, err := domain.DecodeFields[domain.SessionFields](sessions[0])
	require.NoError(t, err)
	assert.Equal(t, key, f.Key)

	first := "ESC-RUN " + id + " run " + r.Run.ID + " wf pr step implement held " + r.Steps[0].ID + " (Implement #7) cause run: step implement failed 1/1 times"
	require.Eventually(t, func() bool { return strings.Contains(promptsFile(t, root), first) }, 20*time.Second, 50*time.Millisecond)
	assert.Contains(t, promptsFile(t, root), "site acme; read its GitHub issue (`gh issue view 7 --repo acme/widget --comments`).")
	assert.Equal(t, "run", m["cause"])
	assert.Equal(t, r.Steps[0].ID, m["held"])
	assert.Contains(t, promptsFile(t, root), "Run "+r.Run.ID+" (workflow pr) needs a human", "the ticket body is in the prompt")

	// The pack prompt is model-only context, not a visible message: the
	// session's journal shows the turn with empty text and the prompt as
	// its context.
	var firstTurn atomic.Pointer[rpc.SessionEvent]
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sub := dial(t, root.AdminSocket())
	go func() {
		_, _ = sub.Subscribe(subCtx, rpc.SessionSubscribeParams{ID: sessions[0].ID}, func(ev rpc.SessionEvent) {
			if ev.Type == rpc.EventTurnStart {
				firstTurn.CompareAndSwap(nil, &ev)
			}
		})
	}()
	require.Eventually(t, func() bool { return firstTurn.Load() != nil }, 20*time.Second, 20*time.Millisecond)
	turn := firstTurn.Load()
	assert.Empty(t, turn.Text, "no visible operator message")
	assert.Contains(t, turn.Context, "ESC-RUN "+id)

	// A restart opens no second chat and sends no second first message.
	stop()
	stop = start()
	defer stop()
	admin = dial(t, root.AdminSocket())
	pass(t, root.Dir, 3)
	assert.Len(t, chatSessions(t, admin), 1)
	assert.Equal(t, 1, strings.Count(promptsFile(t, root), "ESC-RUN "+id))

	// Closing the ticket sends one final message.
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: id}, nil))
	pass(t, root.Dir, 3)
	pass(t, root.Dir, 3)
	require.Eventually(t, func() bool { return strings.Contains(promptsFile(t, root), "escalation "+id+" closed (done)") }, 20*time.Second, 50*time.Millisecond)
	assert.Equal(t, 1, strings.Count(promptsFile(t, root), "escalation "+id+" closed"))
	assert.Equal(t, true, metaEsc(t, getTicket(t, admin, id).Ticket)["final"])
}

// TestEscalationChatPool: a pool quarantine escalation gets its chat with
// the pool prompt.
func TestEscalationChatPool(t *testing.T) {
	root, start := escChatRoot(t, escChatBlock)
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	var task domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "t", Pool: "bad"}, &task))

	var esc domain.Ticket
	// Test controllers tick hourly (#433): a pass spawns the session that
	// quarantines the pool.
	passUntil(t, root.Dir, func() bool {
		var all []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Label: "needs-human"}, &all))
		if len(all) != 1 {
			return false
		}
		esc = getTicket(t, admin, all[0].ID).Ticket
		return metaEsc(t, esc) != nil
	}, "the quarantine opens a chat")
	assert.Equal(t, "escalation:"+esc.ID, metaEsc(t, esc)["key"])
	require.Eventually(t, func() bool {
		p := promptsFile(t, root)
		return strings.Contains(p, "ESC-POOL "+esc.ID+" pool bad site acme: spawn: pool bad repo ")
	}, 20*time.Second, 50*time.Millisecond)
	pass(t, root.Dir, 3)
	assert.Len(t, chatSessions(t, admin), 1, "one chat per ticket")
}

// holdTask files a task as session sess (a worker) and returns its id.
func holdTask(t *testing.T, sess *rpc.Client, title string) string {
	t.Helper()
	var tk domain.Ticket
	require.NoError(t, sess.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: title}, &tk))
	return tk.ID
}

func newWorker(t *testing.T, admin *rpc.Client) (rpc.SessionNewResult, *rpc.Client) {
	t.Helper()
	var s rpc.SessionNewResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &s))
	return s, dial(t, s.Socket)
}

// TestEscalationChatHolds (#379): every path that holds work for a
// human mints one escalation chat through the pack's hold prompt, with
// the hold's cause in the template vars. A worker's needs-human label
// names the worker and its last comment; a guard ask_human names the
// session and the reason; a question gets none.
func TestEscalationChatHolds(t *testing.T) {
	root, start := escChatRoot(t, escChatBlock)
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	ctx := t.Context()
	worker, w := newWorker(t, admin)

	// 1. A worker labels its own ticket.
	id := holdTask(t, w, "Needs the staging key")
	require.NoError(t, w.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{ID: id, Body: "blocked: no access to the staging key"}, nil))
	require.NoError(t, w.Call(ctx, rpc.MethodLabelAdd, rpc.LabelParams{ID: id, Label: "needs-human"}, nil))
	m := metaEsc(t, getTicket(t, admin, id).Ticket)
	require.NotNil(t, m, "the label opened a chat")
	assert.Equal(t, "label", m["cause"])
	assert.Equal(t, id, m["held"])
	want := "ESC-HOLD " + id + " (Needs the staging key) cause label held " + id + " (Needs the staging key) worker " + worker.Ticket.ID + " site acme: blocked: no access to the staging key"
	require.Eventually(t, func() bool { return strings.Contains(promptsFile(t, root), want) }, 20*time.Second, 50*time.Millisecond)

	// 2. A guard ask_human files an approval ticket that gets a chat.
	var g rpc.GuardResult
	require.NoError(t, w.Call(ctx, rpc.MethodGuard, rpc.GuardParams{Action: "merge", Target: "PR 5"}, &g))
	require.Equal(t, domain.GuardAskHuman, g.Decision)
	gm := metaEsc(t, getTicket(t, admin, g.Ticket).Ticket)
	require.NotNil(t, gm, "the guard ask opened a chat")
	assert.Equal(t, "guard", gm["cause"])
	require.Eventually(t, func() bool {
		return strings.Contains(promptsFile(t, root), "ESC-HOLD "+g.Ticket+" (Approve merge by "+worker.Ticket.ID+") cause guard held  () worker "+worker.Ticket.ID+" site acme: merges need a person")
	}, 20*time.Second, 50*time.Millisecond)

	// 3. A question gets no chat; neither does a ticket labeled twice.
	require.NoError(t, w.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: id}, nil))
	require.NoError(t, w.Call(ctx, rpc.MethodReport, rpc.ReportParams{State: rpc.ReportWaiting, Note: "waiting", Question: "which key?"}, nil))
	require.NoError(t, w.Call(ctx, rpc.MethodLabelAdd, rpc.LabelParams{ID: id, Label: "needs-human"}, nil))
	pass(t, root.Dir, 3)
	assert.Len(t, chatSessions(t, admin), 2, "one chat per hold, none for the question")
	assert.Equal(t, 1, strings.Count(promptsFile(t, root), "ESC-HOLD "+id+" "))
}

// TestEscalationChatPowers: the escalation session, with the
// ticket-release grant only, can hand back a ticket another session
// holds, message the worker and comment; a plain worker cannot release
// another's ticket.
func TestEscalationChatPowers(t *testing.T) {
	root, start := escChatRoot(t, escChatBlock)
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	ctx := t.Context()
	worker, w := newWorker(t, admin)
	other, o := newWorker(t, admin)
	id := holdTask(t, w, "held work")
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketUpdate, rpc.UpdateParams{ID: id, Pool: new("dev")}, nil))
	claimAs(t, admin, id, worker.Ticket.ID)
	require.NoError(t, w.Call(ctx, rpc.MethodLabelAdd, rpc.LabelParams{ID: id, Label: "needs-human"}, nil))
	m := metaEsc(t, getTicket(t, admin, id).Ticket)
	require.NotNil(t, m)
	chat := dial(t, filepath.Join(root.SessionDir(m["session"].(string)), "cli.sock"))

	assert.ErrorIs(t, o.Call(ctx, rpc.MethodRelease, rpc.ReleaseParams{ID: id}, nil), domain.ErrNotHolder, "no grant, not the holder")
	_ = other
	require.NoError(t, chat.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{ID: id, Body: "operator says use the sandbox key"}, nil))
	require.NoError(t, chat.Call(ctx, rpc.MethodRelease, rpc.ReleaseParams{ID: id, Reason: "operator unblocked"}, nil))
	got := getTicket(t, admin, id).Ticket
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.Empty(t, got.Holder)
	// Other admin methods stay closed to the chat.
	assert.ErrorIs(t, chat.Call(ctx, rpc.MethodTicketReopen, rpc.IDParams{ID: id}, nil), rpc.ErrForbidden)
	assert.ErrorIs(t, chat.Call(ctx, rpc.MethodDrain, struct{}{}, nil), rpc.ErrForbidden)
	// It reaches the worker session with send (interrupt allowed).
	var msg domain.Ticket
	require.NoError(t, chat.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{
		Kind: domain.KindMessage, Title: "use the sandbox key",
		Fields: json.RawMessage(`{"to":"` + worker.Ticket.ID + `","interrupt":true}`),
	}, &msg))
	assert.Equal(t, domain.KindMessage, msg.Kind)
}

// TestEscalationChatSweepsLabel: a ticket labeled needs-human by the
// admin (no event path) gets its chat from the sweep.
func TestEscalationChatSweepsLabel(t *testing.T) {
	root, start := escChatRoot(t, escChatBlock)
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	var tk domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "stuck", Pool: "ops", Labels: []string{"needs-human"}}, &tk))
	passUntil(t, root.Dir, func() bool { return metaEsc(t, getTicket(t, admin, tk.ID).Ticket) != nil }, "the sweep opens a chat")
	assert.Equal(t, "label", metaEsc(t, getTicket(t, admin, tk.ID).Ticket)["cause"])
}

// TestEscalationNoChat: a workflow without an escalate chat pool files the
// ticket and starts no session.
func TestEscalationNoChat(t *testing.T) {
	root, start := escChatRoot(t, "")
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "7"}})
	closeStep(t, admin, r.Steps[0].ID, "failed")
	esc := escalations(t, admin, r.Run.ID)
	require.Len(t, esc, 1)
	pass(t, root.Dir, 3)
	assert.Empty(t, chatSessions(t, admin))
	assert.Nil(t, metaEsc(t, getTicket(t, admin, esc[0].ID).Ticket))
}

// TestQuestionOptions (JOB-101): a session asks with context and two
// options; attention returns both with the controller's links; answering
// with option 2 delivers the chosen option, its description and the note
// to the asking session.
func TestQuestionOptions(t *testing.T) {
	root, start := poolRoot(t, "1m")
	// A chat pool session claims nothing on its own, so the asked ticket
	// stays held while the question is open.
	f, err := os.OpenFile(filepath.Join(root.Dir, config.FileName), os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fmt.Fprintf(f, "  ask:\n    project: js\n    agent: fake\n    type: chat\n    max_sessions: 2\n    dir: %q\n", root.Dir)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	stop := start()
	defer stop()
	ctx := t.Context()
	admin := dial(t, root.AdminSocket())

	var task domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{
		Title: "Pick a base branch", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`),
	}, &task))
	require.NoError(t, admin.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{ID: task.ID, Body: "tests pass on both branches"}, nil))
	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Pool: "ask"}, &sess))
	w := dial(t, sess.Socket)
	require.NoError(t, w.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: task.ID}, nil))

	var rep rpc.ReportResult
	require.NoError(t, w.Call(ctx, rpc.MethodReport, rpc.ReportParams{
		State: rpc.ReportWaiting, Note: "base?", Question: "Which base branch?",
		Context: "I rebased the fix onto both branches.\nmain has the new API, release does not; the fix needs it there too.",
		Options: []domain.QuestionOption{
			{Title: "main", Description: "Ship in the next minor.", Recommended: true},
			{Title: "release", Description: "Backport the API with the fix."},
		},
	}, &rep))
	require.NotNil(t, rep.Question)
	q := rep.Question

	var att rpc.AttentionResult
	require.NoError(t, admin.Call(ctx, rpc.MethodAttention, struct{}{}, &att))
	var it *rpc.AttentionItem
	for i := range att.Items {
		if att.Items[i].ID == q.ID {
			it = &att.Items[i]
		}
	}
	require.NotNil(t, it, "the question is listed")
	assert.Equal(t, rpc.AttentionQuestion, it.Kind)
	assert.Equal(t, []domain.QuestionOption{
		{ID: 1, Title: "main", Description: "Ship in the next minor.", Recommended: true},
		{ID: 2, Title: "release", Description: "Backport the API with the fix."},
	}, it.Options)
	assert.True(t, strings.HasPrefix(it.Context, "I rebased the fix onto both branches."), it.Context)
	for _, want := range []string{
		"- Ticket: " + task.ID + " (Pick a base branch)",
		"- Issue: https://github.com/acme/widget/issues/7",
		"- Asked by session: " + sess.Ticket.ID,
		"tests pass on both branches",
	} {
		assert.Contains(t, it.Context, want)
	}

	// An option the question does not have is refused; option 2 answers.
	err = admin.Call(ctx, rpc.MethodQuestionAnswer, rpc.AnswerParams{ID: q.ID, Option: 3}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid)
	var ans rpc.AnswerResult
	require.NoError(t, admin.Call(ctx, rpc.MethodQuestionAnswer, rpc.AnswerParams{ID: q.ID, Option: 2, Text: "after the freeze", From: "@op"}, &ans))
	require.NotNil(t, ans.Message)
	want := "Chose option 2: release\nBackport the API with the fix.\n\nNote: after the freeze"
	assert.Equal(t, want, ans.Message.Body)
	assert.Equal(t, "answered", ans.Question.Resolution)
	passEventually(t, root.Dir, func() bool {
		return strings.Contains(promptsFile(t, root), "Chose option 2: release")
	}, "the asking session gets the chosen option")
}
