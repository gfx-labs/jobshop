package control_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// accessRoot has desk.access roles and workflows whose steps reference
// their requester.
func accessRoot(t *testing.T) *controltest.Controller {
	t.Helper()
	t.Parallel()
	root := newConfig().projects("js", "hed").defaultProject("js").pack("pack.cue").idlePool("dev", "").idlePool("hp", "project: hed").with(`
desk:
  access:
    users: {op@x: operator, boss@x: admin, hed@x: operator}
    projects: {hed@x: [hed]}
    tags: {op@x: [retail], boss@x: [platform, retail], hed@x: [hed]}
`).root(t)
	testutil.WriteText(t, filepath.Join(root.Dir, packpkg.FileName), `packs: pk: {
	path:   "."
	prefix: ""
	workflows: {
		ask: steps: [{id: "do", pool: "dev", title: "Do", prompt: "For {{.requested_by}}"}]
		cmd: steps: [{id: "echo", type: "command", run: "printf 'by=%s' '{{.requested_by}}'"}]
		hask: steps: [{id: "do", pool: "hp", title: "Do", prompt: "Do"}]
	}
}
`)
	return controltest.StartWith(t, root)
}

// TestDeskRoles: desk.access decides what a Desk user may call; callers
// without a Desk actor keep the admin socket's full access.
func TestDeskRoles(t *testing.T) {
	c := accessRoot(t)
	admin := c.Admin
	ctx := t.Context()
	call := func(user, method string, params any) error {
		return admin.Call(rpc.WithActor(ctx, rpc.DeskActorPrefix+user), method, params, nil)
	}

	var who rpc.Whoami
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:someone@x"), rpc.MethodWhoami, struct{}{}, &who))
	assert.Equal(t, config.RoleViewer, who.Role, "unlisted users get the default, viewer")
	assert.Empty(t, who.Tags)
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:boss@x"), rpc.MethodWhoami, struct{}{}, &who))
	assert.Equal(t, []string{"platform", "retail"}, who.Tags)

	require.NoError(t, call("someone@x", rpc.MethodTicketList, rpc.ListParams{}))
	require.NoError(t, call("someone@x", rpc.MethodIngestWorkers, struct{}{}), "Desk /api/system and /api/live need ingest.workers for viewers")
	require.ErrorIs(t, call("someone@x", rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask"}), rpc.ErrForbidden)
	require.ErrorIs(t, call("someone@x", rpc.MethodTicketCreate, rpc.CreateParams{Title: "t"}), rpc.ErrForbidden)

	var r rpc.RunResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:op@x"), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask"}, &r))
	require.ErrorIs(t, call("op@x", rpc.MethodReload, struct{}{}), rpc.ErrForbidden)
	require.ErrorIs(t, call("op@x", rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID, Repin: true}), rpc.ErrForbidden, "repin swaps hook authority and stays admin-only")

	// Operator cannot edit a step's command definition, spoof message sender,
	// or forge meta.requester on a ticket.
	badFields, _ := json.Marshal(domain.StepFields{
		Run: r.Run.ID, Step: "do", Type: config.StepCommand,
		CommandSpec: &domain.CommandSpec{Argv: []string{"echo", "pwned"}},
	})
	require.ErrorIs(t, call("op@x", rpc.MethodTicketUpdate, rpc.UpdateParams{ID: r.Steps[0].ID, Fields: badFields}), rpc.ErrForbidden)
	require.ErrorIs(t, call("op@x", rpc.MethodTicketCreate, rpc.CreateParams{
		Title: "spoof", Meta: json.RawMessage(`{"requester":{"user":"boss@x"}}`),
	}), rpc.ErrForbidden)
	require.ErrorIs(t, call("op@x", rpc.MethodTicketUpdate, rpc.UpdateParams{
		ID: r.Run.ID, Meta: json.RawMessage(`{"requester":{"user":"boss@x"}}`),
	}), rpc.ErrForbidden)
	var msg domain.Ticket
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:op@x"), rpc.MethodTicketCreate, rpc.CreateParams{
		Kind:   domain.KindMessage,
		Title:  "hi",
		Fields: json.RawMessage(`{"from":"desk:boss@x","to":"pool:dev"}`),
	}, &msg))
	mf, err := domain.DecodeFields[domain.MessageFields](msg)
	require.NoError(t, err)
	assert.Equal(t, "desk:op@x", mf.From, "operator cannot spoof message sender")

	require.NoError(t, call("boss@x", rpc.MethodReload, struct{}{}))
	require.NoError(t, admin.Call(ctx, rpc.MethodReload, struct{}{}, nil), "no Desk actor: admin socket access")
}

// TestRunRequester: a run records who it is for on itself and its steps,
// a step's prompt and command name them, and a session's runs inherit them.
func TestRunRequester(t *testing.T) {
	c := accessRoot(t)
	admin := c.Admin
	ctx := t.Context()

	var r rpc.RunResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:op@x"), rpc.MethodRunStart, rpc.RunStartParams{
		Workflow: "ask", Key: "a", Inputs: map[string]any{"requested_by": "boss@x"},
	}, &r))
	assert.Equal(t, "op@x", domain.RequesterOf(r.Run.Meta))
	require.Len(t, r.Steps, 1)
	assert.Equal(t, "op@x", domain.RequesterOf(r.Steps[0].Meta))
	assert.Equal(t, "For op@x", r.Steps[0].Body, "inputs cannot override requested_by")

	err := admin.Call(rpc.WithActor(ctx, "desk:op@x"), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "b", RequestedBy: "boss@x"}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden, "a Desk user cannot start a run for someone else")

	err = admin.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "bad", RequestedBy: "carol\nSigned-off-by: fake"}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid, "non-printable requested_by is rejected")

	var cli rpc.RunResult
	require.NoError(t, admin.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "c", RequestedBy: "carol@x"}, &cli))
	assert.Equal(t, "carol@x", domain.RequesterOf(cli.Run.Meta))

	var mine []domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodRunList, rpc.RunListParams{RequestedBy: "carol@x"}, &mine))
	require.Len(t, mine, 1)
	assert.Equal(t, cli.Run.ID, mine[0].ID)

	// Command auto-step renders {{.requested_by}} from the run's requester.
	var cmdRun rpc.RunResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:op@x"), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "cmd", Key: "cmd-1"}, &cmdRun))
	c.PassUntil(func() bool {
		var shown rpc.RunResult
		require.NoError(t, admin.Call(ctx, rpc.MethodRunShow, rpc.IDParams{ID: cmdRun.Run.ID}, &shown))
		return shown.Run.Status == domain.StatusClosed
	}, "command step with {{.requested_by}} should finish")
	var shownCmd rpc.RunResult
	require.NoError(t, admin.Call(ctx, rpc.MethodRunShow, rpc.IDParams{ID: cmdRun.Run.ID}, &shownCmd))
	sf, err := domain.DecodeFields[domain.StepFields](shownCmd.Steps[0])
	require.NoError(t, err)
	assert.Equal(t, "by=op@x", sf.Output)

	sess := newSession(t, admin, rpc.SessionNewParams{Agent: "fake", Pool: "dev"})
	s := c.Dial(sess.Socket)
	require.NoError(t, s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: r.Steps[0].ID}, nil))
	var prompt rpc.SessionPromptResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionPrompt, rpc.SessionPromptParams{ID: sess.Ticket.ID}, &prompt))
	assert.Contains(t, prompt.Text, "Requested-by: op@x")

	var follow rpc.RunResult
	require.NoError(t, s.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "d"}, &follow))
	assert.Equal(t, "op@x", domain.RequesterOf(follow.Run.Meta), "a session's run inherits its ticket's requester")
}

// TestDeskProjectLimit: a user in desk.access.projects reads, changes and
// is notified about only its projects, and cannot call what spans them all.
func TestDeskProjectLimit(t *testing.T) {
	c := accessRoot(t)
	admin := c.Admin
	ctx := t.Context()
	hed := rpc.WithActor(ctx, rpc.DeskActorPrefix+"hed@x")
	events, _ := subscribe(hed, t, c, c.Root.AdminSocket(), rpc.EventsSubscribeParams{})

	var other, mine domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "js work"}, &other))
	require.NoError(t, admin.Call(hed, rpc.MethodTicketCreate, rpc.CreateParams{Title: "hed work"}, &mine))
	assert.Equal(t, "hed", mine.Project, "the only listed project is the default")
	require.ErrorIs(t, admin.Call(hed, rpc.MethodTicketCreate, rpc.CreateParams{Title: "x", Project: "js"}, nil), rpc.ErrForbidden)
	require.ErrorIs(t, admin.Call(hed, rpc.MethodTicketCreate, rpc.CreateParams{Title: "x", ParentID: other.ID}, nil), rpc.ErrForbidden)

	var list []domain.Ticket
	require.NoError(t, admin.Call(hed, rpc.MethodTicketList, rpc.ListParams{}, &list))
	require.Len(t, list, 1)
	assert.Equal(t, mine.ID, list[0].ID)
	require.ErrorIs(t, admin.Call(hed, rpc.MethodTicketList, rpc.ListParams{Project: "js"}, nil), rpc.ErrForbidden)

	require.NoError(t, admin.Call(hed, rpc.MethodTicketShow, rpc.IDParams{ID: mine.ID}, nil))
	for method, params := range map[string]any{
		rpc.MethodTicketShow:  rpc.IDParams{ID: other.ID},
		rpc.MethodTicketGraph: rpc.GraphParams{ID: other.ID},
		rpc.MethodTicketTrace: rpc.TraceParams{ID: other.ID},
		rpc.MethodCommentAdd:  rpc.CommentParams{ID: other.ID, Body: "hi"},
		rpc.MethodTicketClose: rpc.CloseParams{ID: other.ID},
		rpc.MethodEdgeAdd:     rpc.EdgeParams{From: mine.ID, To: other.ID, Kind: domain.EdgeBlocks},
		rpc.MethodRunStart:    rpc.RunStartParams{Workflow: "ask"},
		rpc.MethodConfigShow:  struct{}{},
		rpc.MethodSessionNew:  rpc.SessionNewParams{Agent: "fake", Pool: "dev"},
	} {
		assert.ErrorIs(t, admin.Call(hed, method, params, nil), rpc.ErrForbidden, method)
	}

	var run rpc.RunResult
	require.NoError(t, admin.Call(hed, rpc.MethodRunStart, rpc.RunStartParams{Workflow: "hask"}, &run))
	require.NoError(t, admin.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask"}, nil))
	var runs []domain.Ticket
	require.NoError(t, admin.Call(hed, rpc.MethodRunList, rpc.RunListParams{}, &runs))
	require.Len(t, runs, 1)
	assert.Equal(t, run.Run.ID, runs[0].ID)

	// Events arrive in order, so the js ticket's create came before this.
	require.Eventually(t, func() bool { return events.has(rpc.EventKindTicket, "create", mine.ID) }, controltest.DialWait, 10*time.Millisecond)
	for _, ev := range events.get() {
		assert.NotEqual(t, other.ID, ev.ID, "no events about another project's tickets")
	}
}

// TestChatSenderPrompts: chat sessions inject prompt rules matching the
// message sender's identity, role, tags, and combinations of them;
// session.prompt --sender previews them before sending.
func TestChatSenderPrompts(t *testing.T) {
	t.Parallel()
	root := newConfig().chatPool("chat", "prompt: CHAT-BASE").with(`
desk:
  access:
    users: {alice@x: admin, bob@x: operator}
    tags: {alice@x: [retail, platform], bob@x: [retail]}
prompt_rules:
  - {name: retail-team, text: RETAIL-TEAM, match: {chat: true, tags: [retail]}}
  - {name: retail-op, text: RETAIL-OP, match: {chat: true, roles: [operator], tags: [retail]}}
  - {name: admin-rule, text: ADMIN-RULE, match: {chat: true, roles: [admin]}}
  - {name: bob-only, text: BOB-ONLY, match: {chat: true, senders: [bob@x]}}
`).root(t)
	c := startPool(t, root)
	ctx := t.Context()
	admin := c.Admin

	// Send from bob@x (operator + retail) and wait for delivery.
	var bobSent rpc.SessionSendResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:bob@x"), rpc.MethodSessionSend, rpc.SessionSendParams{
		Pool: "chat", Key: "desk:bob-chat", Text: "hi from bob",
	}, &bobSent))
	bobEv := &events{}
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sub := c.Dial(root.AdminSocket())
	go func() {
		_, _ = sub.Subscribe(subCtx, rpc.SessionSubscribeParams{ID: bobSent.Session}, bobEv.add)
	}()
	c.PassEventually(func() bool {
		return bobEv.has(rpc.EventText, "echo: hi from bob") && bobEv.has(rpc.EventTurnEnd, "end_turn")
	},
		"bob message delivered")

	var bobCtx string
	for _, e := range bobEv.get() {
		if e.Type == rpc.EventTurnStart {
			bobCtx = e.Context
		}
	}
	assert.Contains(t, bobCtx, "CHAT-BASE")
	assert.Contains(t, bobCtx, "RETAIL-TEAM")
	assert.Contains(t, bobCtx, "RETAIL-OP")
	assert.Contains(t, bobCtx, "BOB-ONLY")
	assert.NotContains(t, bobCtx, "ADMIN-RULE")

	// session.prompt --sender previews matching rules for another sender on this session.
	var alicePreview rpc.SessionPromptResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionPrompt, rpc.SessionPromptParams{
		ID: bobSent.Session, Sender: "alice@x",
	}, &alicePreview))
	assert.Equal(t, []string{"admin-rule"}, alicePreview.Rules, "retail-team already sent; admin-rule is new for alice@x")
	assert.Contains(t, alicePreview.Text, "=== rule:retail-team (unchanged, not sent) ===")
	assert.Contains(t, alicePreview.Text, "=== rule:admin-rule (new) ===")
	assert.NotContains(t, alicePreview.Text, "RETAIL-OP")
	assert.NotContains(t, alicePreview.Text, "BOB-ONLY")

	// Start a separate chat as alice@x (admin + retail, platform) and confirm her turn prompt.
	var aliceSent rpc.SessionSendResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:alice@x"), rpc.MethodSessionSend, rpc.SessionSendParams{
		Pool: "chat", Key: "desk:alice-chat", Text: "hi from alice",
	}, &aliceSent))
	aliceEv := &events{}
	sub2 := c.Dial(root.AdminSocket())
	go func() {
		_, _ = sub2.Subscribe(subCtx, rpc.SessionSubscribeParams{ID: aliceSent.Session}, aliceEv.add)
	}()
	c.PassEventually(func() bool {
		return aliceEv.has(rpc.EventText, "echo: hi from alice") && aliceEv.has(rpc.EventTurnEnd, "end_turn")
	},
		"alice message delivered")

	var aliceCtx string
	for _, e := range aliceEv.get() {
		if e.Type == rpc.EventTurnStart {
			aliceCtx = e.Context
		}
	}
	assert.Contains(t, aliceCtx, "RETAIL-TEAM")
	assert.Contains(t, aliceCtx, "ADMIN-RULE")
	assert.NotContains(t, aliceCtx, "RETAIL-OP")
	assert.NotContains(t, aliceCtx, "BOB-ONLY")
}

// TestMultiIdentityMapping: external channel actors listed under
// desk.access.identities inherit their canonical user's role, projects, tags,
// prompt rules and run requester attribution.
func TestMultiIdentityMapping(t *testing.T) {
	t.Parallel()
	root := newConfig().projects("js", "hed").defaultProject("js").pack("pack.cue").
		fakePool("hp", "project: hed").
		chatPool("chat", "prompt: CHAT").with(`
desk:
  access:
    users: {alice@x: admin, bob@x: operator}
    projects: {bob@x: [hed]}
    tags: {alice@x: [retail, platform], bob@x: [hed]}
    identities:
      alice@x: ["discord:111", "slack:U1"]
      bob@x: ["discord:222"]
prompt_rules:
  - {name: retail-admin, text: RETAIL-ADMIN, match: {chat: true, roles: [admin], tags: [retail]}}
`).root(t)
	testutil.WriteText(t, filepath.Join(root.Dir, packpkg.FileName), `packs: pk: {
	path: "."
	prefix: ""
	workflows: hask: steps: [{id: "do", pool: "hp", title: "Do", prompt: "For {{.requested_by}}"}]
}
`)
	c := startPool(t, root)
	ctx := t.Context()
	admin := c.Admin

	var who rpc.Whoami
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "discord:111"), rpc.MethodWhoami, struct{}{}, &who))
	assert.Equal(t, "alice@x", who.User)
	assert.Equal(t, config.RoleAdmin, who.Role)
	assert.Equal(t, []string{"retail", "platform"}, who.Tags)

	require.NoError(t, admin.Call(rpc.WithActor(ctx, "discord:222"), rpc.MethodWhoami, struct{}{}, &who))
	assert.Equal(t, "bob@x", who.User)
	assert.Equal(t, config.RoleOperator, who.Role)
	assert.Equal(t, []string{"hed"}, who.Projects)
	assert.Equal(t, []string{"hed"}, who.Tags)

	// Project limits and requester attribution apply to mapped external identities.
	require.ErrorIs(t, admin.Call(rpc.WithActor(ctx, "discord:222"), rpc.MethodTicketCreate, rpc.CreateParams{Title: "nope", Project: "js"}, nil), rpc.ErrForbidden)
	var run rpc.RunResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "discord:222"), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "hask", Key: "k1"}, &run))
	assert.Equal(t, "bob@x", domain.RequesterOf(run.Run.Meta))
	assert.Equal(t, "For bob@x", run.Steps[0].Body)

	// Prompt rules resolve mapped external identities to their canonical user's role + tags.
	var sent rpc.SessionSendResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "discord:111"), rpc.MethodSessionSend, rpc.SessionSendParams{
		Pool: "chat", Key: "desk:ext-chat", Text: "hello from discord",
	}, &sent))
	ev := &events{}
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_, _ = c.Dial(root.AdminSocket()).Subscribe(subCtx, rpc.SessionSubscribeParams{ID: sent.Session}, ev.add)
	}()
	c.PassEventually(func() bool {
		return ev.has(rpc.EventText, "echo: hello from discord") && ev.has(rpc.EventTurnEnd, "end_turn")
	},
		"discord message delivered")
	var turnCtx string
	for _, e := range ev.get() {
		if e.Type == rpc.EventTurnStart {
			turnCtx = e.Context
		}
	}
	assert.Contains(t, turnCtx, "RETAIL-ADMIN")
}

// TestRoomsThreadsAndPassiveMessages: empty mention-mode rooms stay suspended
// while multiple humans exchange passive notes; mentioning @agent wakes the
// room with all preceding notes; forking a thread off a reply seeds its
// hidden context from the parent room journal.
func TestRoomsThreadsAndPassiveMessages(t *testing.T) {
	t.Parallel()
	root := newConfig().chatPool("chat", "prompt: ROOM-PROMPT").with(`
desk:
  access:
    users: {alice@x: admin, bob@x: operator}
    identities: {bob@x: ["discord:222"]}
`).root(t)
	c := startPool(t, root)
	ctx := t.Context()
	admin := c.Admin

	// 1. Create an empty mention-mode room: starts suspended, no host process yet.
	var room rpc.SessionInfo
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:alice@x"), rpc.MethodChatManage, rpc.ChatManageParams{
		Action: "room", Pool: "chat", Name: "Retail Ops", ReplyMode: "mention",
	}, &room))
	require.NotNil(t, room.Ticket)
	rf, err := domain.DecodeFields[domain.SessionFields](*room.Ticket)
	require.NoError(t, err)
	assert.True(t, rf.Room)
	assert.True(t, rf.Suspended)
	assert.Equal(t, "mention", rf.ReplyMode)

	// 2. Subscribe and exchange passive human-only messages (no @agent mention).
	roomEv := &events{}
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_, _ = c.Dial(root.AdminSocket()).Subscribe(subCtx, rpc.SessionSubscribeParams{ID: room.ID}, roomEv.add)
	}()

	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:alice@x"), rpc.MethodSessionSend, rpc.SessionSendParams{
		ID: room.ID, Text: "bob should we ship v2 tonight?",
	}, nil))
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "discord:222"), rpc.MethodSessionSend, rpc.SessionSendParams{
		ID: room.ID, Text: "yes after checking tests",
	}, nil))

	require.Eventually(t, func() bool {
		return roomEv.has(rpc.EventNote, "bob should we ship v2 tonight?") &&
			roomEv.has(rpc.EventNote, "yes after checking tests")
	}, controltest.DialWait, 10*time.Millisecond, "passive notes stream live to room subscribers")
	assert.False(t, roomEv.has(rpc.EventTurnStart, ""), "passive room notes do not wake the agent")

	// 3. Mention @agent: room wakes, claims all preceding passive notes + mention in one turn.
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:alice@x"), rpc.MethodSessionSend, rpc.SessionSendParams{
		ID: room.ID, Text: "@agent summarize our plan",
	}, nil))
	c.PassEventually(func() bool {
		return roomEv.has(rpc.EventText, "echo: ") && roomEv.has(rpc.EventTurnEnd, "end_turn")
	}, "mention wakes room agent")

	var replySeq int64
	var turnMsgs []string
	for _, e := range roomEv.get() {
		if e.Type == rpc.EventTurnStart {
			for _, m := range e.Messages {
				turnMsgs = append(turnMsgs, m.From+":"+m.Text)
			}
		}
		if e.Type == rpc.EventText && replySeq == 0 {
			replySeq = e.Seq
		}
	}
	assert.Equal(t, []string{
		"desk:alice@x:bob should we ship v2 tonight?",
		"discord:222:yes after checking tests",
		"desk:alice@x:@agent summarize our plan",
	}, turnMsgs, "preceding passive discussion is delivered ahead of the mention")
	require.Greater(t, replySeq, int64(0))

	// 4. Fork a thread off the agent reply seq: inherits room excerpt in hidden context.
	var thread rpc.SessionInfo
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "discord:222"), rpc.MethodChatManage, rpc.ChatManageParams{
		Action: "thread", ParentSession: room.ID, RootSeq: replySeq, Text: "drill into the test plan",
	}, &thread))
	tf, err := domain.DecodeFields[domain.SessionFields](*thread.Ticket)
	require.NoError(t, err)
	assert.Equal(t, room.ID, tf.ParentSession)
	assert.Equal(t, replySeq, tf.RootSeq)

	threadEv := &events{}
	go func() {
		_, _ = c.Dial(root.AdminSocket()).Subscribe(subCtx, rpc.SessionSubscribeParams{ID: thread.ID}, threadEv.add)
	}()
	c.PassEventually(func() bool {
		return threadEv.has(rpc.EventText, "echo: drill into the test plan") && threadEv.has(rpc.EventTurnEnd, "end_turn")
	}, "thread message delivered")
	var threadCtx string
	for _, e := range threadEv.get() {
		if e.Type == rpc.EventTurnStart {
			threadCtx = e.Context
		}
	}
	assert.Contains(t, threadCtx, `Thread forked from room "Retail Ops"`)
	assert.Contains(t, threadCtx, "bob should we ship v2 tonight?")
	assert.Contains(t, threadCtx, "anchored message")

	// 5. Switch room to always mode; explicit no_reply still stays passive.
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:alice@x"), rpc.MethodChatManage, rpc.ChatManageParams{
		Action: "mode", ID: room.ID, ReplyMode: "always",
	}, nil))
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:alice@x"), rpc.MethodSessionSend, rpc.SessionSendParams{
		ID: room.ID, Text: "side note only", NoReply: true,
	}, nil))
	require.Eventually(t, func() bool {
		return roomEv.has(rpc.EventNote, "side note only")
	}, controltest.DialWait, 10*time.Millisecond)
}
