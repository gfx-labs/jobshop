package desk

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	deskv1 "github.com/gfx-labs/jobshop/pkg/transport/desk/gen/jobshop/desk/v1"
	"github.com/gfx-labs/jobshop/pkg/transport/desk/gen/jobshop/desk/v1/deskv1connect"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func csrfInterceptor(extra ...map[string]string) connect.Option {
	return connect.WithInterceptors(connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			req.Header().Set(CSRFHeader, "1")
			for _, h := range extra {
				for k, v := range h {
					req.Header().Set(k, v)
				}
			}
			return next(ctx, req)
		}
	}))
}

type csrfStreamTransport struct {
	base    http.RoundTripper
	headers map[string]string
}

func (t csrfStreamTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	clone := r.Clone(r.Context())
	clone.Header.Set(CSRFHeader, "1")
	for k, v := range t.headers {
		clone.Header.Set(k, v)
	}
	return t.base.RoundTrip(clone)
}

func connectClient(srv *httptest.Server, basePath string, headers map[string]string, opts ...connect.ClientOption) deskv1connect.DeskServiceClient {
	hc := &http.Client{Transport: csrfStreamTransport{base: srv.Client().Transport, headers: headers}}
	return deskv1connect.NewDeskServiceClient(hc, srv.URL+basePath, opts...)
}

func TestConnectUnaryAndAuth(t *testing.T) {
	roomFields, _ := json.Marshal(domain.SessionFields{
		Key: "room:releases-1", DisplayName: "Releases", Named: true, Room: true,
		ReplyMode: "mention", Prompt: "Summarize releases.", Suspended: true, Agent: "a",
	})
	ctl := &fakeCtl{results: map[string]any{
		rpc.MethodWhoami: rpc.Whoami{
			Actor: "desk:alice@x", User: "alice@x", Admin: true,
			Role: "operator", Projects: []string{"retail"}, Tags: []string{"release"},
			ChatPools: []string{"retail-chat"},
		},
		rpc.MethodSessionList: []rpc.SessionInfo{
			{ID: "r1", Alive: false, Ticket: &domain.Ticket{ID: "r1", Pool: "retail-chat", Status: domain.StatusOpen, Fields: roomFields, UpdatedAt: time.Now().UTC()}},
		},
		rpc.MethodChatManage: rpc.SessionInfo{
			ID: "r1", DisplayName: "Releases", Alive: false,
			Ticket: &domain.Ticket{ID: "r1", Pool: "retail-chat", Status: domain.StatusOpen, Fields: roomFields},
		},
		rpc.MethodSessionSend: rpc.SessionSendResult{
			Session: "r1", Message: domain.Ticket{ID: "m1"},
		},
		rpc.MethodTicketShow: rpc.ShowResult{
			Ticket: domain.Ticket{ID: "r1", Kind: domain.KindSession, Pool: "retail-chat", Fields: roomFields},
		},
		rpc.MethodAttention: rpc.AttentionResult{
			Items: []rpc.AttentionItem{{Kind: rpc.AttentionQuestion, ID: "q1", Title: "Ship it?", Repo: "acme/app", Ref: "#42"}},
		},
		rpc.MethodRoomBindingList: []domain.RoomBinding{
			{Gateway: "discord", Channel: "111", Session: "r1", Label: "#releases", Direction: domain.BindingBidirectional},
			{Gateway: "slack", Channel: "C222", Session: "r1", Label: "#releases", Direction: domain.BindingOutbound},
		},
		rpc.MethodRoomBindingPut: domain.RoomBinding{
			Gateway: "teams", Channel: "T333", Session: "r1", Label: "Releases", Direction: domain.BindingBidirectional,
		},
		rpc.MethodRoomBindingDelete: rpc.DeleteResult{Removed: true},
		rpc.MethodGatewayPut: domain.GatewayRecord{
			Name: "discord", Kind: "discord", Label: "GFX Discord", Enabled: true, Status: "connected",
		},
		rpc.MethodGatewayList: []domain.GatewayRecord{
			{Name: "discord", Kind: "discord", Label: "GFX Discord", Enabled: true, Status: "connected"},
		},
		rpc.MethodGatewayStateSet: domain.GatewayState{
			Gateway: "discord", Scope: "channel:111", Session: "r1", Channel: "111", LastSeq: 15, Revision: 2,
		},
		rpc.MethodGatewayStateGet: domain.GatewayState{
			Gateway: "discord", Scope: "channel:111", Session: "r1", Channel: "111", LastSeq: 15, Revision: 2,
		},
	}}

	srv := httptest.NewServer(New(Config{
		ChatPool:       "operator",
		BasePath:       "/desk/",
		UserHeader:     "X-User",
		TrustedProxies: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")},
	}, ctl, nil).Handler())
	defer srv.Close()

	// Without CSRF header, Desk guard refuses ConnectRPC POST.
	noCSRF := deskv1connect.NewDeskServiceClient(srv.Client(), srv.URL+"/desk")
	_, err := noCSRF.GetWhoami(t.Context(), connect.NewRequest(&deskv1.GetWhoamiRequest{}))
	require.Error(t, err)

	// With CSRF + trusted proxy user header under /desk base path, ConnectRPC works (both Protobuf & JSON).
	for _, tc := range []struct {
		name string
		opts []connect.ClientOption
	}{
		{name: "proto"},
		{name: "json", opts: []connect.ClientOption{connect.WithProtoJSON()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := connectClient(srv, "/desk", map[string]string{"X-User": "alice@x"}, tc.opts...)
			who, err := cli.GetWhoami(t.Context(), connect.NewRequest(&deskv1.GetWhoamiRequest{}))
			require.NoError(t, err)
			assert.Equal(t, "alice@x", who.Msg.User)
			assert.Equal(t, "operator", who.Msg.Role)
			assert.Equal(t, []string{"retail"}, who.Msg.Projects)
			assert.Equal(t, []string{"release"}, who.Msg.Tags)
			assert.Equal(t, []string{"retail-chat"}, who.Msg.ChatPools)
			assert.Equal(t, deskAPIVersion, who.Msg.ApiVersion)

			chats, err := cli.ListChats(t.Context(), connect.NewRequest(&deskv1.ListChatsRequest{}))
			require.NoError(t, err)
			assert.Equal(t, "retail-chat", chats.Msg.DefaultPool)
			assert.Equal(t, []string{"retail-chat"}, chats.Msg.Pools)
			require.Len(t, chats.Msg.Sessions, 1)
			assert.Equal(t, "Releases", chats.Msg.Sessions[0].Title)
			assert.True(t, chats.Msg.Sessions[0].Room)
			assert.Equal(t, "Summarize releases.", chats.Msg.Sessions[0].Prompt)
			require.Len(t, chats.Msg.Sessions[0].Bindings, 2)
			assert.Equal(t, "discord", chats.Msg.Sessions[0].Bindings[0].Gateway)
			assert.Equal(t, "slack", chats.Msg.Sessions[0].Bindings[1].Gateway)

			sent, err := cli.SendChat(t.Context(), connect.NewRequest(&deskv1.SendChatRequest{
				Gateway: "discord", Channel: "111", Text: "status update", NoReply: true,
				Origin: &deskv1.MessageOrigin{Gateway: "discord", Channel: "111", MessageId: "d-42", Author: "alice"},
			}))
			require.NoError(t, err)
			assert.Equal(t, "r1", sent.Msg.Session)
			assert.Equal(t, "m1", sent.Msg.MessageId)

			bound, err := cli.BindRoom(t.Context(), connect.NewRequest(&deskv1.BindRoomRequest{
				Session: "r1", Gateway: "teams", Channel: "T333", Label: "Releases",
			}))
			require.NoError(t, err)
			assert.Equal(t, "teams", bound.Msg.Binding.Gateway)
			assert.Equal(t, "bidirectional", bound.Msg.Binding.Direction)

			bindings, err := cli.ListRoomBindings(t.Context(), connect.NewRequest(&deskv1.ListRoomBindingsRequest{Session: "r1"}))
			require.NoError(t, err)
			require.Len(t, bindings.Msg.Bindings, 2)

			unbound, err := cli.UnbindRoom(t.Context(), connect.NewRequest(&deskv1.UnbindRoomRequest{
				Gateway: "teams", Channel: "T333", Session: "r1",
			}))
			require.NoError(t, err)
			assert.True(t, unbound.Msg.Removed)

			gw, err := cli.UpsertGateway(t.Context(), connect.NewRequest(&deskv1.UpsertGatewayRequest{
				Name: "discord", Kind: "discord", Label: "GFX Discord", Status: "connected", Seen: true,
			}))
			require.NoError(t, err)
			assert.Equal(t, "connected", gw.Msg.Gateway.Status)

			gws, err := cli.ListGateways(t.Context(), connect.NewRequest(&deskv1.ListGatewaysRequest{Kind: "discord"}))
			require.NoError(t, err)
			require.Len(t, gws.Msg.Gateways, 1)

			st, err := cli.SetGatewayState(t.Context(), connect.NewRequest(&deskv1.SetGatewayStateRequest{
				Gateway: "discord", Scope: "channel:111", Session: "r1", Channel: "111", LastSeq: 15,
			}))
			require.NoError(t, err)
			assert.Equal(t, int64(15), st.Msg.State.LastSeq)

			gotSt, err := cli.GetGatewayState(t.Context(), connect.NewRequest(&deskv1.GetGatewayStateRequest{
				Gateway: "discord", Scope: "channel:111",
			}))
			require.NoError(t, err)
			assert.Equal(t, int64(2), gotSt.Msg.State.Revision)

			att, err := cli.ListAttention(t.Context(), connect.NewRequest(&deskv1.ListAttentionRequest{}))
			require.NoError(t, err)
			require.Len(t, att.Msg.Items, 1)
			assert.Equal(t, "Ship it?", att.Msg.Items[0].Title)
			assert.Equal(t, "acme/app #42", att.Msg.Items[0].Why)
		})
	}
	_ = csrfInterceptor()
}

func TestConnectStreamSessionAndLive(t *testing.T) {
	now := time.Now().UTC()
	roomFields, _ := json.Marshal(domain.SessionFields{
		Key: "room:ops-1", DisplayName: "Ops", Named: true, Room: true, ReplyMode: "mention", Agent: "a",
	})
	ctl := &fakeCtl{
		results: map[string]any{
			rpc.MethodWhoami:      rpc.Whoami{Actor: "admin", Admin: true, ChatPools: []string{"operator"}},
			rpc.MethodSessionList: []rpc.SessionInfo{{ID: "r1", Alive: true, Ticket: &domain.Ticket{ID: "r1", Pool: "operator", Status: domain.StatusOpen, Fields: roomFields, UpdatedAt: now}}},
			rpc.MethodAttention:   rpc.AttentionResult{Items: []rpc.AttentionItem{{Kind: rpc.AttentionTicket, ID: "js-1", Title: "Needs review"}}},
			rpc.MethodTicketList:  []domain.Ticket{},
			rpc.MethodDeskConfig:  map[string]any{},
			rpc.MethodLearnList:   []domain.Learning{},
			rpc.MethodLearnEdits:  []domain.MemoryEdit{},
		},
		session: []rpc.SessionEvent{
			{Session: "r1", Type: rpc.EventState, Status: domain.StatusOpen, First: 1},
			{Session: "r1", Type: rpc.EventNote, Time: &now, Text: "Build #9 passed", Messages: []rpc.PromptMessage{{ID: "m1", From: "js-w1", Text: "Build #9 passed"}}},
			{Session: "r1", Seq: 2, Type: rpc.EventText, Text: "All green."},
		},
		events: []rpc.Event{
			{Kind: rpc.EventKindReady},
		},
	}
	srv := httptest.NewServer(New(Config{ChatPool: "operator"}, ctl, nil).Handler())
	defer srv.Close()

	cli := connectClient(srv, "", nil)

	// 1. StreamSession delivers typed events + stream end over HTTP/1.1 Connect streaming.
	sStream, err := cli.StreamSession(t.Context(), connect.NewRequest(&deskv1.StreamSessionRequest{Id: "r1"}))
	require.NoError(t, err)
	defer func() { _ = sStream.Close() }()
	var gotTypes []string
	var sawEnd bool
	for sStream.Receive() {
		msg := sStream.Msg()
		switch p := msg.Payload.(type) {
		case *deskv1.StreamSessionResponse_Event:
			gotTypes = append(gotTypes, p.Event.Type)
			if p.Event.Type == rpc.EventNote {
				require.Len(t, p.Event.Messages, 1)
				assert.Equal(t, "js-w1", p.Event.Messages[0].From)
				assert.Equal(t, "Build #9 passed", p.Event.Messages[0].Text)
			}
		case *deskv1.StreamSessionResponse_End:
			sawEnd = true
		}
	}
	require.NoError(t, sStream.Err())
	assert.Equal(t, []string{rpc.EventState, rpc.EventNote, rpc.EventText}, gotTypes)
	assert.True(t, sawEnd)

	// 2. StreamLive delivers typed chats + attention + overview snapshots.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lStream, err := cli.StreamLive(ctx, connect.NewRequest(&deskv1.StreamLiveRequest{}))
	require.NoError(t, err)
	defer func() { _ = lStream.Close() }()
	var sawChats, sawAttention bool
	for lStream.Receive() {
		switch p := lStream.Msg().Payload.(type) {
		case *deskv1.StreamLiveResponse_Chats:
			sawChats = len(p.Chats.Sessions) == 1 && p.Chats.Sessions[0].Title == "Ops"
		case *deskv1.StreamLiveResponse_Attention:
			sawAttention = len(p.Attention.Items) == 1 && p.Attention.Items[0].Title == "Needs review"
		}
		if sawChats && sawAttention {
			cancel()
			break
		}
	}
	assert.True(t, sawChats, "StreamLive should emit typed chats snapshot")
	assert.True(t, sawAttention, "StreamLive should emit typed attention snapshot")
}
