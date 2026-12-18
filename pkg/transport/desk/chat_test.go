package desk

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func postJSON(h http.Handler, path, body string, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Host = "127.0.0.1:7480"
	req.Header.Set(CSRFHeader, "1")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestChatSend(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{rpc.MethodSessionSend: rpc.SessionSendResult{Session: "s1"}}}
	h := New(Config{ChatPool: "operator"}, ctl, nil).Handler()

	// By key: the gateway's key in the chat pool, so Matrix and Desk share it.
	w := postJSON(h, "/api/chat/send", `{"key":"matrix:!r:$root","text":"hi"}`, nil)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, rpc.MethodSessionSend+` {"pool":"operator","key":"matrix:!r:$root","text":"hi"}`, ctl.calls[len(ctl.calls)-1])

	// By session: an rw attach, which the controller checks against the pool.
	w = postJSON(h, "/api/chat/send", `{"session":"s9","text":"stop","interrupt":true}`, nil)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, rpc.MethodSessionSend+` {"id":"s9","text":"stop","interrupt":true,"attach":true}`, ctl.calls[len(ctl.calls)-1])

	// Selecting a managed chat needs no all-session lookup or rw-attach grant.
	fields, err := json.Marshal(domain.SessionFields{Key: "desk:chosen"})
	require.NoError(t, err)
	ctl.results[rpc.MethodTicketShow] = rpc.ShowResult{Ticket: domain.Ticket{ID: "s1", Kind: domain.KindSession, Fields: fields}}
	ctl.calls = nil
	w = postJSON(h, "/api/chat/send", `{"session":"s1","key":"desk:chosen","text":"selected"}`, nil)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, []string{rpc.MethodTicketShow + ` {"id":"s1"}`, rpc.MethodSessionSend + ` {"id":"s1","text":"selected"}`}, ctl.calls)
	assert.Equal(t, http.StatusBadRequest, postJSON(h, "/api/chat/send", `{"session":"s1","key":"desk:other","text":"x"}`, nil).Code)

	for name, body := range map[string]string{
		"empty":   `{"key":"k","text":"  "}`,
		"both":    `{"key":"k","session":"s","text":"x"}`,
		"neither": `{"text":"x"}`,
		"bad":     `{`,
		"long":    `{"key":"k","text":"` + strings.Repeat("a", maxChatText+1) + `"}`,
	} {
		assert.Equal(t, http.StatusBadRequest, postJSON(h, "/api/chat/send", body, nil).Code, name)
	}

	// A refused rw attach is a 400 with the controller's reason.
	ctl.results[rpc.MethodSessionSend] = fmt.Errorf("%w: pool does not allow rw attach", domain.ErrInvalid)
	w = postJSON(h, "/api/chat/send", `{"session":"s9","text":"x"}`, nil)
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Contains(t, w.Body.String(), "rw attach")
}

func TestChatWritesGuarded(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{rpc.MethodSessionSend: rpc.SessionSendResult{Session: "s1"}}}
	h := New(Config{ChatPool: "operator"}, ctl, nil).Handler()
	req := httptest.NewRequest(http.MethodPost, "/api/chat/send", strings.NewReader(`{"key":"k","text":"x"}`))
	req.Host = "127.0.0.1:7480"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusForbidden, w.Code, "no CSRF header")
	w = postJSON(h, "/api/chat/send", `{"key":"k","text":"x"}`, map[string]string{"Origin": "http://evil.example"})
	assert.Equal(t, http.StatusForbidden, w.Code, "cross origin")
	assert.Empty(t, ctl.calls, "refused writes reach no controller")
	w = postJSON(h, "/api/chat/send", `{"key":"k","text":"x"}`, map[string]string{"Origin": "http://127.0.0.1:7480"})
	assert.Equal(t, http.StatusOK, w.Code, "same origin")

	// No chat pool: key sends are refused.
	h = New(Config{}, ctl, nil).Handler()
	assert.Equal(t, http.StatusBadRequest, postJSON(h, "/api/chat/send", `{"key":"k","text":"x"}`, nil).Code)
}

func TestChatList(t *testing.T) {
	sess := func(id, pool, key string) rpc.SessionInfo {
		f, _ := json.Marshal(domain.SessionFields{Key: key, Agent: "a"})
		return rpc.SessionInfo{ID: id, Alive: true, Ticket: &domain.Ticket{ID: id, Pool: pool, Fields: f}}
	}
	ctl := &fakeCtl{results: map[string]any{
		rpc.MethodSessionList: []rpc.SessionInfo{
			sess("s1", "operator", "matrix:!r:$e"), sess("s2", "dev", ""), sess("s3", "operator", "desk:abc"),
			sess("s4", "esc-chat", "escalation:js-e"),
		},
		rpc.MethodWhoami: rpc.Whoami{Actor: "admin", Admin: true, ChatPools: []string{"operator", "retail-chat"}},
	}}
	h := New(Config{ChatPool: "operator", ChatHistory: time.Hour}, ctl, nil).Handler()
	var out struct {
		Pool     string        `json:"pool"`
		Pools    []string      `json:"pools"`
		Sessions []ChatSession `json:"sessions"`
	}
	get(t, h, "/api/chat", &out)
	assert.Equal(t, []string{
		rpc.MethodSessionList + " {}",
		rpc.MethodSessionList + ` {"since":3600000000000}`,
		rpc.MethodRoomBindingList + " {}",
		rpc.MethodWhoami + " {}",
	}, ctl.calls, "closed chats are bounded by ChatHistory, never the full history")
	assert.Equal(t, "operator", out.Pool)
	assert.Equal(t, []string{"operator", "retail-chat"}, out.Pools)
	require.Len(t, out.Sessions, 2)
	assert.Equal(t, "desk:abc", out.Sessions[0].Key)
	assert.Equal(t, "escalation:js-e", out.Sessions[1].Key, "managed chats include escalations but exclude gateway sessions")

	// When a project-limited user cannot see Desk's default ChatPool, fall back
	// to their first accessible chat pool.
	ctl.results[rpc.MethodWhoami] = rpc.Whoami{Actor: "desk:hed@x", Admin: true, ChatPools: []string{"hed-chat"}}
	get(t, h, "/api/chat", &out)
	assert.Equal(t, "hed-chat", out.Pool)
	assert.Equal(t, []string{"hed-chat"}, out.Pools)
}

func TestChatListRoomsAndThreads(t *testing.T) {
	mk := func(id, pool string, status domain.Status, f domain.SessionFields) rpc.SessionInfo {
		f.Agent = "a"
		raw, _ := json.Marshal(f)
		return rpc.SessionInfo{ID: id, Alive: !f.Suspended, Ticket: &domain.Ticket{ID: id, Pool: pool, Status: status, Fields: raw}}
	}
	ctl := &fakeCtl{results: map[string]any{rpc.MethodSessionList: []rpc.SessionInfo{
		mk("r1", "retail", domain.StatusOpen, domain.SessionFields{Key: "discord:chan-1", DisplayName: "Retail", Room: true, ReplyMode: "mention", Prompt: "Summarize deploys.", Suspended: true}),
		mk("th1", "retail", domain.StatusOpen, domain.SessionFields{Key: "thread:r1:5:a1", DisplayName: "Fix chart", ParentSession: "r1", RootSeq: 5, RootMessage: "m-5"}),
		mk("th2", "retail", domain.StatusClosed, domain.SessionFields{Key: "thread:r1:6:b2", DisplayName: "Old thread", ParentSession: "r1", RootSeq: 6}),
	}}}
	h := New(Config{ChatPool: "operator"}, ctl, nil).Handler()
	var out struct {
		Sessions []ChatSession `json:"sessions"`
	}
	get(t, h, "/api/chat", &out)
	require.Len(t, out.Sessions, 3)
	assert.True(t, out.Sessions[0].Room)
	assert.Equal(t, "retail", out.Sessions[0].Pool)
	assert.Equal(t, "mention", out.Sessions[0].ReplyMode)
	assert.Equal(t, "Summarize deploys.", out.Sessions[0].Prompt)
	assert.Equal(t, "suspended", out.Sessions[0].State)
	assert.Equal(t, 1, out.Sessions[0].ThreadCount, "only open child threads count")
	assert.Equal(t, "r1", out.Sessions[1].ParentSession)
	assert.Equal(t, int64(5), out.Sessions[1].RootSeq)
	assert.Equal(t, "m-5", out.Sessions[1].RootMessage)
}

// TestChatSendEscalation: an escalation:<ticket> key goes to the chat
// pool the controller recorded in meta.escalation (#379), not Desk's.
func TestChatSendEscalation(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{
		rpc.MethodSessionSend: rpc.SessionSendResult{Session: "s1"},
		rpc.MethodTicketShow: rpc.ShowResult{Ticket: domain.Ticket{
			ID:   "js-e",
			Meta: []byte(`{"escalation":{"key":"escalation:js-e","pool":"esc-chat","session":"s1"}}`),
		}},
	}}
	h := New(Config{ChatPool: "operator"}, ctl, nil).Handler()
	w := postJSON(h, "/api/chat/send", `{"key":"escalation:js-e","text":"resume it"}`, nil)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, rpc.MethodSessionSend+` {"pool":"esc-chat","key":"escalation:js-e","text":"resume it"}`, ctl.calls[len(ctl.calls)-1])

	// A ticket without that chat is refused.
	ctl.results[rpc.MethodTicketShow] = rpc.ShowResult{Ticket: domain.Ticket{ID: "js-x"}}
	w = postJSON(h, "/api/chat/send", `{"key":"escalation:js-x","text":"x"}`, nil)
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func calls(ctl *fakeCtl, method string) []string {
	var out []string
	for _, c := range ctl.calls {
		if m, body, _ := strings.Cut(c, " "); m == method {
			out = append(out, body)
		}
	}
	return out
}

// TestAttentionChatAttaches (#606): a click asks the controller for the
// item's chat and only attaches: no session.send, no ticket write, so no
// new turn starts.
func TestAttentionChatAttaches(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{
		rpc.MethodAttentionChat: rpc.AttentionChatResult{Kind: "stale", ID: "js-9", Key: "attention:stale:js-9", Session: "s7", Pool: "operator"},
	}}
	h := New(Config{ChatPool: "operator", Root: t.TempDir()}, ctl, nil).Handler()
	w := postJSON(h, "/api/attention/chat", `{"kind":"stale","id":"js-9","title":"orphan task"}`, nil)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var c rpc.AttentionChatResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &c))
	assert.Equal(t, rpc.AttentionChatResult{Kind: "stale", ID: "js-9", Key: "attention:stale:js-9", Session: "s7", Pool: "operator"}, c)
	chats := calls(ctl, rpc.MethodAttentionChat)
	require.Len(t, chats, 1)
	var p rpc.AttentionChatParams
	require.NoError(t, json.Unmarshal([]byte(chats[0]), &p))
	assert.Equal(t, rpc.AttentionChatParams{Kind: "stale", ID: "js-9", Title: "orphan task"}, p)
	assert.Empty(t, calls(ctl, rpc.MethodSessionSend))
	assert.Empty(t, calls(ctl, rpc.MethodTicketUpdate))

	w = postJSON(h, "/api/attention/chat", `{"kind":"stale","id":"a b"}`, nil)
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

// TestSessionEvents pages the journal before a seq and decodes it the
// way session.subscribe does.
func TestSessionEvents(t *testing.T) {
	frames := []rpc.JournalFrame{
		{Seq: 5, T: 1000, From: "controller", Msg: json.RawMessage(`{"method":"session/prompt","params":{"prompt":[{"type":"text","text":"hi"}]}}`)},
		{Seq: 6, T: 1001, From: "agent", Msg: json.RawMessage(`{"method":"session/update","params":{"update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"hmm"}}}}`)},
		{Seq: 7, T: 1002, From: "agent", Msg: json.RawMessage(`{"method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"t1","title":"Read","status":"in_progress","rawInput":{"intent":"Look at a","path":"a.go"}}}}`)},
		{Seq: 8, T: 1003, From: "agent", Msg: json.RawMessage(`{"method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"t1","status":"completed","rawOutput":"package a"}}}`)},
		{Seq: 9, T: 1004, From: "agent", Msg: json.RawMessage(`{"method":"session/update","params":{"update":{"sessionUpdate":"usage_update","used":1200,"size":200000}}}`)},
		// A reconnect resumes with session/load: the agent replays the
		// conversation, which is history and shows nothing.
		{Seq: 10, T: 1005, From: "controller", Msg: json.RawMessage(`{"id":2,"method":"session/load","params":{}}`)},
		{Seq: 11, T: 1005, From: "agent", Msg: json.RawMessage(`{"method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"old reply"}}}}`)},
		{Seq: 12, T: 1005, From: "agent", Msg: json.RawMessage(`{"id":2,"result":{}}`)},
	}
	ctl := &fakeCtl{results: map[string]any{rpc.MethodSessionJournal: rpc.SessionJournalResult{Frames: frames}}}
	h := New(Config{}, ctl, nil).Handler()
	var got SessionEvents
	get(t, h, "/api/session/s1/events?before=13&limit=9", &got)
	assert.Equal(t, int64(4), got.First)
	assert.Equal(t, rpc.MethodSessionJournal+` {"id":"s1","since_seq":3,"limit":9}`, ctl.calls[0])
	var types []string
	for _, e := range got.Events {
		types = append(types, e.Type)
	}
	assert.Equal(t, []string{"turn_start", "reasoning", "tool", "tool", "usage"}, types)
	assert.Equal(t, `{"intent":"Look at a","path":"a.go"}`, got.Events[2].Tool.Input)
	assert.Equal(t, "Read", got.Events[3].Tool.Title, "title carried from the start frame")
	assert.Equal(t, "a.go", got.Events[3].Tool.Target, "target carried from the start frame")
	assert.Equal(t, "Look at a", got.Events[3].Tool.Intent)
	assert.Equal(t, "package a", got.Events[3].Tool.Output)
	assert.Equal(t, &rpc.Usage{Used: 1200, Size: 200000}, got.Events[4].Usage)

	w := get(t, h, "/api/session/s1/events?before=1", nil)
	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestChatCancel(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{rpc.MethodSessionCancel: rpc.SessionCancelResult{ID: "s1", Cancelled: true}}}
	h := New(Config{}, ctl, nil).Handler()
	w := postJSON(h, "/api/chat/cancel", `{"session":"s1"}`, nil)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.JSONEq(t, `{"id":"s1","cancelled":true}`, w.Body.String())
	assert.Equal(t, rpc.MethodSessionCancel+` {"id":"s1"}`, ctl.calls[0])
}
