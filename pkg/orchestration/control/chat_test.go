package control_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// events collects a subscription's events.
type events struct {
	mu  sync.Mutex
	all []rpc.SessionEvent
}

func (e *events) add(ev rpc.SessionEvent) { e.mu.Lock(); e.all = append(e.all, ev); e.mu.Unlock() }

func (e *events) get() []rpc.SessionEvent {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]rpc.SessionEvent(nil), e.all...)
}

func (e *events) has(typ, text string) bool {
	for _, ev := range e.get() {
		if ev.Type == typ && strings.Contains(ev.Text+ev.StopReason, text) {
			return true
		}
	}
	return false
}

// TestSessionSendSubscribe starts a chat session by pool and key, streams
// its turn through session.subscribe, resumes the stream by seq, and
// interrupts a busy turn.
func TestSessionSendSubscribe(t *testing.T) {
	root, start := poolRoot(t, "1m")
	f, err := os.OpenFile(filepath.Join(root.Dir, config.FileName), os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fmt.Fprintf(f, "  chat:\n    project: js\n    agent: fake\n    type: chat\n    prompt: CHAT-POOL-PROMPT\n    dir: %q\n", root.Dir)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	stop := start()
	defer stop()
	ctx := t.Context()
	admin := dial(t, root.AdminSocket())

	// Ticket pools do not start sessions by key.
	err = admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{Pool: "dev", Key: "k", Text: "hi"}, nil)
	assert.ErrorIs(t, err, domain.ErrInvalid)

	var sent rpc.SessionSendResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{Pool: "chat", Key: "matrix:r:1", Text: "hello"}, &sent))
	assert.True(t, sent.Started)
	var again rpc.SessionSendResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{Pool: "chat", Key: "matrix:r:1", Text: "again"}, &again))
	assert.Equal(t, sent.Session, again.Session, "same key, same session")
	assert.False(t, again.Started)

	sub := dial(t, root.AdminSocket())
	var ev events
	subCtx, cancel := context.WithCancel(ctx)
	done := make(chan rpc.SessionSubscribeResult, 1)
	go func() {
		res, _ := sub.Subscribe(subCtx, rpc.SessionSubscribeParams{ID: sent.Session}, ev.add)
		done <- res
	}()
	passEventually(t, root.Dir, func() bool { return ev.has(rpc.EventText, "echo: again") && ev.has(rpc.EventTurnEnd, "end_turn") },
		"messages delivered")
	got := ev.get()
	// The pool prompt leads the first message turn only.
	prompted := 0
	for _, e := range got {
		if e.Type == rpc.EventTurnStart && strings.Contains(e.Context, "CHAT-POOL-PROMPT") {
			prompted++
			assert.NotContains(t, e.Text, "<messages>")
			assert.Contains(t, e.RawPrompt, "<messages>")
			assert.NotEmpty(t, e.Messages)
		}
	}
	assert.Equal(t, 1, prompted, "pool prompt on the first chat turn")
	assert.Equal(t, rpc.EventState, got[0].Type)
	assert.Equal(t, domain.StatusOpen, got[0].Status)
	assert.EqualValues(t, 1, got[0].First, "full replay starts at the journal beginning")
	var tool *rpc.ToolSummary
	for _, e := range got {
		if e.Type == rpc.EventTool && e.Tool.Status == "completed" {
			tool = e.Tool
		}
	}
	require.NotNil(t, tool)
	assert.Equal(t, "Reading", tool.Title, "title carried from the start frame")
	cancel()
	res := <-done
	require.Positive(t, res.Seq)

	// Tail starts at the last N frames (#614): nothing older is sent.
	var evTail events
	tailCtx, tailCancel := context.WithCancel(ctx)
	go func() {
		r, _ := sub.Subscribe(tailCtx, rpc.SessionSubscribeParams{ID: sent.Session, Tail: 3}, evTail.add)
		done <- r
	}()
	passEventually(t, root.Dir, func() bool {
		for _, e := range evTail.get() {
			if e.Seq == res.Seq {
				return true
			}
		}
		return false
	}, "tail reached the last frame")
	tailCancel()
	<-done
	require.Greater(t, evTail.get()[0].First, int64(1), "tail advertises the raw history cursor")
	for _, e := range evTail.get() {
		if e.Seq > 0 {
			assert.Greater(t, e.Seq, res.Seq-3, "only the last 3 frames")
		}
	}
	// Reconnect from the last seq: only new events arrive.
	var ev2 events
	subCtx, cancel = context.WithCancel(ctx)
	defer cancel()
	go func() {
		res, _ := sub.Subscribe(subCtx, rpc.SessionSubscribeParams{ID: sent.Session, SinceSeq: res.Seq}, ev2.add)
		done <- res
	}()
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{ID: sent.Session, Text: "hold on"}, nil))
	passEventually(t, root.Dir, func() bool {
		_, err := os.Stat(filepath.Join(root.Dir, "held"))
		return err == nil
	}, "turn held")
	// Interrupt the held turn; the message is delivered right after.
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{ID: sent.Session, Text: "stop", Interrupt: true}, nil))
	passEventually(t, root.Dir, func() bool { return ev2.has(rpc.EventTurnEnd, "cancelled") && ev2.has(rpc.EventText, "echo: stop") },
		"interrupt delivered")
	for _, e := range ev2.get() {
		if e.Seq > 0 {
			assert.Greater(t, e.Seq, res.Seq)
		}
		assert.NotContains(t, e.Text, "again", "old events not replayed")
	}

	// Stop (#535): session.cancel ends the held turn and sends nothing.
	passEventually(t, root.Dir, func() bool {
		var sessions []rpc.SessionInfo
		if err := admin.Call(ctx, rpc.MethodSessionList, rpc.SessionListParams{}, &sessions); err != nil {
			return false
		}
		for _, session := range sessions {
			if session.ID == sent.Session {
				return !session.Busy
			}
		}
		return false
	}, "interrupt reply finished before idle cancel")
	require.NoError(t, os.Remove(filepath.Join(root.Dir, "held")))
	var idle rpc.SessionCancelResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionCancel, rpc.IDParams{ID: sent.Session}, &idle))
	assert.False(t, idle.Cancelled)
	cancels := func() int {
		n := 0
		for _, e := range ev2.get() {
			if e.Type == rpc.EventTurnEnd && e.StopReason == "cancelled" {
				n++
			}
		}
		return n
	}
	before := cancels()
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{ID: sent.Session, Text: "hold on"}, nil))
	passEventually(t, root.Dir, func() bool {
		_, err := os.Stat(filepath.Join(root.Dir, "held"))
		return err == nil
	}, "turn held")
	var stopped rpc.SessionCancelResult
	passEventually(t, root.Dir, func() bool {
		return admin.Call(ctx, rpc.MethodSessionCancel, rpc.IDParams{ID: sent.Session}, &stopped) == nil && stopped.Cancelled
	}, "session cancelled")
	passEventually(t, root.Dir, func() bool { return cancels() == before+1 }, "cancel turn ended")
	require.ErrorIs(t, admin.Call(ctx, rpc.MethodSessionCancel, rpc.IDParams{ID: "js-nope"}, nil), domain.ErrInvalid)

	// Closing the session ends the stream with a state event.
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: sent.Session}, nil))
	// Closing wakes the stream through the controller's event subscription.
	var r rpc.SessionSubscribeResult
	passEventually(t, root.Dir, func() bool {
		select {
		case r = <-done:
			return true
		default:
			return false
		}
	}, "subscribe did not end on close")
	assert.True(t, r.Closed)
	assert.Equal(t, "done", r.Resolution)
	last := ev2.get()[len(ev2.get())-1]
	assert.Equal(t, rpc.EventState, last.Type)
	assert.Equal(t, domain.StatusClosed, last.Status)
}

// TestChatPoolKeys: two keys get two sessions, a key keeps its session
// across a controller restart, rw attach sends need attach: rw, and an
// idle chat session is reaped after its pool's idle TTL.
func TestChatPoolKeys(t *testing.T) {
	root, start := poolRoot(t, "1m")
	f, err := os.OpenFile(filepath.Join(root.Dir, config.FileName), os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fmt.Fprintf(f, "  chat:\n    project: js\n    agent: fake\n    type: chat\n    attach: rw\n    idle_timeout: 3s\n    dir: %q\n", root.Dir)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	stop := start()
	ctx := t.Context()
	admin := dial(t, root.AdminSocket())

	send := func(p rpc.SessionSendParams) (rpc.SessionSendResult, error) {
		var res rpc.SessionSendResult
		err := admin.Call(ctx, rpc.MethodSessionSend, p, &res)
		return res, err
	}
	a, err := send(rpc.SessionSendParams{Pool: "chat", Key: "matrix:r:a", Text: "one"})
	require.NoError(t, err)
	b, err := send(rpc.SessionSendParams{Pool: "chat", Key: "matrix:r:b", Text: "two"})
	require.NoError(t, err)
	assert.True(t, a.Started)
	assert.True(t, b.Started)
	assert.NotEqual(t, a.Session, b.Session, "two keys, two sessions")

	// rw attach: allowed on the chat pool, a probe sends nothing.
	probe, err := send(rpc.SessionSendParams{ID: a.Session, Attach: true})
	require.NoError(t, err)
	assert.Empty(t, probe.Message.ID)
	_, err = send(rpc.SessionSendParams{ID: a.Session, Text: "via attach", Attach: true})
	require.NoError(t, err)

	// A manual session in no pool refuses rw attach.
	var manual domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Project: "js", Agent: "fake"}, &manual))
	_, err = send(rpc.SessionSendParams{ID: manual.ID, Attach: true})
	assert.ErrorIs(t, err, domain.ErrInvalid)

	// The same key after a controller restart reaches the same session.
	stop()
	stop = start()
	defer func() { stop() }()
	admin = dial(t, root.AdminSocket())
	again, err := send(rpc.SessionSendParams{Pool: "chat", Key: "matrix:r:a", Text: "back"})
	require.NoError(t, err)
	assert.Equal(t, a.Session, again.Session, "same key, same session after restart")
	assert.False(t, again.Started)

	// With no more messages the idle TTL closes it as idle: move the
	// controller's fake clock past it (JOB-73). The restarted session may
	// not have armed its idle poll yet, so each attempt moves it again.
	var s rpc.ShowResult
	passEventually(t, root.Dir, func() bool {
		advance(t, root.Dir, 4*time.Second)
		return admin.Call(ctx, rpc.MethodTicketShow, rpc.IDParams{ID: b.Session}, &s) == nil && s.Ticket.Status == domain.StatusClosed
	}, "idle chat session closed")
	assert.Equal(t, "idle", s.Ticket.Resolution)
}

// TestHumanSlot: a chat pool with max_sessions 1 starts one session over
// the cap for a human send, then refuses the next new key (#190).
func TestHumanSlot(t *testing.T) {
	root, start := poolRoot(t, "1m")
	f, err := os.OpenFile(filepath.Join(root.Dir, config.FileName), os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fmt.Fprintf(f, "  chat:\n    project: js\n    agent: fake\n    type: chat\n    max_sessions: 1\n    dir: %q\n", root.Dir)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	stop := start()
	defer stop()
	ctx := t.Context()
	admin := dial(t, root.AdminSocket())
	send := func(key string) error {
		var res rpc.SessionSendResult
		return admin.Call(ctx, rpc.MethodSessionSend, rpc.SessionSendParams{Pool: "chat", Key: key, Text: "hi"}, &res)
	}
	require.NoError(t, send("a"))
	require.NoError(t, send("b"), "the reserved human slot")
	assert.ErrorIs(t, send("c"), domain.ErrConflict)
	require.NoError(t, send("a"), "an open key still reaches its session")
	var res rpc.SessionNewResult
	err = admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Project: "js", Pool: "chat"}, &res)
	assert.ErrorIs(t, err, domain.ErrConflict)
}

func TestChatAttachments(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, fmt.Sprintf(`default_project: js
projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
pools:
  operator:
    project: js
    agent: fake
    type: chat
    dir: $ROOT
`, os.Args[0]))
	c := controltest.Start(t, root, control.Options{})
	var imageBytes bytes.Buffer
	require.NoError(t, png.Encode(&imageBytes, image.NewRGBA(image.Rect(0, 0, 8, 8))))
	document := strings.Repeat("document stays outside prompt\n", 1500) + "終わり"
	files := []rpc.AttachmentContent{{Name: "screenshot.png", MimeType: "image/png", Data: imageBytes.Bytes()}, {Name: "notes.txt", MimeType: "text/plain", Data: []byte(document)}}
	var chat rpc.SessionInfo
	c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "new", Pool: "operator", Name: "attachments", Attachments: files}, &chat)
	var journal rpc.SessionJournalResult
	var documentPath string
	c.PassUntil(func() bool {
		c.Call(rpc.MethodSessionJournal, rpc.SessionJournalParams{ID: chat.ID}, &journal)
		for _, frame := range journal.Frames {
			var request struct {
				Method string            `json:"method"`
				Params acp.PromptRequest `json:"params"`
			}
			if json.Unmarshal(frame.Msg, &request) != nil || request.Method != "session/prompt" {
				continue
			}
			require.Len(t, request.Params.Prompt, 3)
			assert.NotContains(t, request.Params.Prompt[0].Text.Text, document[:200])
			require.NotNil(t, request.Params.Prompt[1].Image)
			assert.Equal(t, "image/png", request.Params.Prompt[1].Image.MimeType)
			assert.NotEmpty(t, request.Params.Prompt[1].Image.Data)
			link := request.Params.Prompt[2].ResourceLink
			require.NotNil(t, link)
			assert.Equal(t, "notes.txt", link.Name)
			u, err := url.Parse(link.Uri)
			require.NoError(t, err)
			assert.Equal(t, "file", u.Scheme)
			documentPath = u.Path
			assert.True(t, strings.HasPrefix(documentPath, root.SessionDir(chat.ID)+string(os.PathSeparator)))
			data, err := os.ReadFile(documentPath)
			require.NoError(t, err)
			assert.Equal(t, document, string(data))
			return true
		}
		return false
	}, "attachments never reached ACP prompt")
	for _, invalid := range []rpc.AttachmentContent{
		{Name: "../escape.txt", MimeType: "text/plain", Data: []byte("text")},
		{Name: "wrong.png", MimeType: "image/png", Data: []byte("not an image")},
		{Name: "large.txt", MimeType: "text/plain", Data: bytes.Repeat([]byte("x"), (2<<20)+1)},
	} {
		require.ErrorIs(t, c.Admin.Call(t.Context(), rpc.MethodSessionSend, rpc.SessionSendParams{ID: chat.ID, Attachments: []rpc.AttachmentContent{invalid}}, nil), domain.ErrInvalid)
	}
	c.Stop()
	controltest.Start(t, root, control.Options{})
	data, err := os.ReadFile(documentPath)
	require.NoError(t, err)
	assert.Equal(t, document, string(data), "linked documents survive controller restart")
}

func TestManagedChatDismissal(t *testing.T) {
	t.Parallel()
	cfg := fmt.Sprintf(`default_project: js
projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
pools:
  operator:
    project: js
    agent: fake
    type: chat
    max_sessions: 4
    dir: $ROOT
escalation:
  chat_pool: operator
  hold_prompt: "Discuss {{.ticket}}: {{.body}}"
attention:
  prestart_max: 1
`, os.Args[0])
	for _, kind := range []string{"escalation", "attention", "converted"} {
		t.Run(kind, func(t *testing.T) {
			root := controltest.NewRoot(t, cfg)
			c := controltest.Start(t, root, control.Options{})
			label := "needs-human"
			if kind == "attention" {
				label = "question"
			}
			var source domain.Ticket
			c.Call(rpc.MethodTicketCreate, rpc.CreateParams{Title: "Operator decision", Labels: []string{label}}, &source)
			key := "escalation:" + source.ID
			if kind == "attention" {
				key = "attention:question:" + source.ID
			}
			var chat domain.Ticket
			c.PassUntil(func() bool {
				var sessions []domain.Ticket
				c.Call(rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindSession}, &sessions)
				for _, s := range sessions {
					f, err := domain.DecodeFields[domain.SessionFields](s)
					require.NoError(t, err)
					if f.Key == key {
						chat = s
						return true
					}
				}
				return false
			}, "managed chat was not started")
			if kind == "converted" {
				var converted rpc.SessionInfo
				c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "convert", ID: chat.ID, Name: "ongoing discussion"}, &converted)
				assert.Equal(t, chat.ID, converted.ID)
				var sourceView rpc.ShowResult
				c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: source.ID}, &sourceView)
				assert.Equal(t, domain.StatusOpen, sourceView.Ticket.Status)
				fields, err := domain.DecodeFields[domain.SessionFields](*converted.Ticket)
				require.NoError(t, err)
				assert.True(t, fields.Named)
				assert.Equal(t, key, fields.Key)
				require.ErrorIs(t, c.Admin.Call(t.Context(), rpc.MethodChatManage, rpc.ChatManageParams{Action: "resolve", ID: chat.ID}, nil), domain.ErrInvalid)
				c.Call(rpc.MethodSessionSend, rpc.SessionSendParams{ID: chat.ID, Text: "Continue independently"}, nil)
				c.PassUntil(func() bool {
					var journal rpc.SessionJournalResult
					c.Call(rpc.MethodSessionJournal, rpc.SessionJournalParams{ID: chat.ID}, &journal)
					var decoder rpc.EventDecoder
					for _, frame := range journal.Frames {
						if event, ok := decoder.Decode(frame.Seq, frame.T, frame.From, frame.Msg); ok && event.Type == rpc.EventTurnStart && event.Text == "Continue independently" {
							return true
						}
					}
					return false
				}, "converted conversation did not accept a message")
				c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: source.ID}, nil)
				c.Pass(2)
				var shown rpc.ShowResult
				c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: chat.ID}, &shown)
				assert.Equal(t, domain.StatusOpen, shown.Ticket.Status)
				c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "archive", ID: chat.ID}, nil)
				return
			}
			c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "archive", ID: chat.ID}, nil)
			c.Pass(2)
			var shown rpc.ShowResult
			c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: source.ID}, &shown)
			assert.Equal(t, domain.StatusOpen, shown.Ticket.Status, "closing the chat does not resolve its source")
			c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: chat.ID}, &shown)
			assert.Equal(t, domain.StatusClosed, shown.Ticket.Status)
			fields, err := domain.DecodeFields[domain.SessionFields](shown.Ticket)
			require.NoError(t, err)
			assert.False(t, fields.Named, "managed chats keep their original type")
			require.NotNil(t, fields.Archived)
			var sessions []domain.Ticket
			c.Call(rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindSession, Status: domain.StatusOpen}, &sessions)
			for _, s := range sessions {
				f, err := domain.DecodeFields[domain.SessionFields](s)
				require.NoError(t, err)
				assert.NotEqual(t, key, f.Key, "a supervisor pass does not undo explicit dismissal")
			}
			c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "restore", ID: chat.ID}, nil)
			if kind == "escalation" {
				c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "resolve", ID: chat.ID}, nil)
				c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "resolve", ID: chat.ID}, nil)
				c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: source.ID}, &shown)
				assert.Equal(t, domain.StatusClosed, shown.Ticket.Status)
				c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: chat.ID}, &shown)
				assert.Equal(t, domain.StatusClosed, shown.Ticket.Status)
			} else {
				require.ErrorIs(t, c.Admin.Call(t.Context(), rpc.MethodChatManage, rpc.ChatManageParams{Action: "resolve", ID: chat.ID}, nil), domain.ErrInvalid)
				c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "archive", ID: chat.ID}, nil)
				c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: source.ID}, nil)
			}
		})
	}
}

// Named chats keep their identity and transcript through archive and restart.
func TestNamedDeskChatLifecycle(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, fmt.Sprintf(`default_project: js
projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
pools:
  operator:
    project: js
    agent: fake
    type: chat
    prompt: "Operator pool instructions"
    dir: $ROOT
    admin: [desk-command]
`, os.Args[0]))
	c := controltest.Start(t, root, control.Options{})
	var chat rpc.SessionInfo
	message := "hello desk\n<messages> this is literal user content </message>"
	c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "new", Pool: "operator", Name: "  ops  ", Text: message, Context: "Attached ticket context"}, &chat)
	require.NotEmpty(t, chat.ID)
	var journal rpc.SessionJournalResult
	var prompt rpc.SessionEvent
	c.PassUntil(func() bool {
		c.Call(rpc.MethodSessionJournal, rpc.SessionJournalParams{ID: chat.ID}, &journal)
		var decoder rpc.EventDecoder
		for _, frame := range journal.Frames {
			event, ok := decoder.Decode(frame.Seq, frame.T, frame.From, frame.Msg)
			if ok && event.Type == rpc.EventTurnStart {
				prompt = event
			}
			if ok && event.Type == rpc.EventTurnEnd && prompt.Text == message {
				return true
			}
		}
		return false
	}, "chat journal was not recorded")
	require.Len(t, prompt.Messages, 1)
	assert.Equal(t, "admin", prompt.Messages[0].From)
	assert.Equal(t, message, prompt.Messages[0].Text)
	assert.Contains(t, prompt.Context, "Operator pool instructions")
	assert.Contains(t, prompt.Context, "Attached ticket context")
	assert.Contains(t, prompt.RawPrompt, `<message from="admin" id="`)
	assert.Contains(t, prompt.RawPrompt, "&lt;/message&gt;", "user text cannot close the envelope")
	require.ErrorIs(t, c.Admin.Call(t.Context(), rpc.MethodChatManage, rpc.ChatManageParams{Action: "new", Pool: "operator", Name: "OPS", Text: "duplicate"}, nil), domain.ErrConflict)
	c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "rename", ID: chat.ID, Name: "operations"}, nil)
	var command rpc.Event
	c.Call(rpc.MethodDeskCommand, rpc.DeskCommandParams{Session: chat.ID, Action: "navigate", Args: map[string]string{"view": "trace", "ref": chat.ID}}, &command)
	assert.Equal(t, chat.ID, command.Session)
	require.ErrorIs(t, c.Admin.Call(t.Context(), rpc.MethodDeskCommand, rpc.DeskCommandParams{Session: chat.ID, Action: "cancel"}, nil), domain.ErrInvalid)
	var original rpc.ShowResult
	c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: chat.ID}, &original)
	before, err := domain.DecodeFields[domain.SessionFields](original.Ticket)
	require.NoError(t, err)
	require.NotEmpty(t, before.ACPSession)
	c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "archive", ID: chat.ID}, nil)
	c.Stop()
	c = controltest.Start(t, root, control.Options{})
	c.Call(rpc.MethodChatManage, rpc.ChatManageParams{Action: "restore", ID: chat.ID}, &chat)
	assert.Equal(t, "operations", chat.DisplayName)
	var restored rpc.SessionJournalResult
	c.Call(rpc.MethodSessionJournal, rpc.SessionJournalParams{ID: chat.ID}, &restored)
	assert.GreaterOrEqual(t, len(restored.Frames), len(journal.Frames), "archive and restore do not discard the journal")
	var shown rpc.ShowResult
	c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: chat.ID}, &shown)
	fields, err := domain.DecodeFields[domain.SessionFields](shown.Ticket)
	require.NoError(t, err)
	assert.True(t, fields.Named)
	assert.Nil(t, fields.Archived)
	assert.True(t, fields.Suspended)
	assert.Equal(t, domain.StatusOpen, shown.Ticket.Status)
	assert.Equal(t, before.ACPSession, fields.ACPSession)
	c.Call(rpc.MethodSessionSend, rpc.SessionSendParams{ID: chat.ID, Text: "continue restored desk chat"}, nil)
	c.PassUntil(func() bool {
		c.Call(rpc.MethodSessionJournal, rpc.SessionJournalParams{ID: chat.ID}, &restored)
		var decoder rpc.EventDecoder
		for _, frame := range restored.Frames {
			event, ok := decoder.Decode(frame.Seq, frame.T, frame.From, frame.Msg)
			if ok && frame.Seq > journal.Frames[len(journal.Frames)-1].Seq && event.Type == rpc.EventTurnStart && strings.Contains(event.Text, "continue restored desk chat") {
				assert.Equal(t, "continue restored desk chat", event.Text)
				assert.NotEmpty(t, event.Context)
				assert.NotContains(t, event.Text, "resumed after")
				return true
			}
		}
		return false
	}, "restored conversation did not accept a message")
	c.Call(rpc.MethodTicketShow, rpc.IDParams{ID: chat.ID}, &shown)
	fields, err = domain.DecodeFields[domain.SessionFields](shown.Ticket)
	require.NoError(t, err)
	assert.Equal(t, before.ACPSession, fields.ACPSession, "restore loads the same ACP conversation")
}
