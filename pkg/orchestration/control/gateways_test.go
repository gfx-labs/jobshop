package control_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestMultiGatewayRooms verifies declarative + dynamic room bindings stored in
// the database, cross-gateway bridging with echo suppression, direction/relay
// enforcement, passive worker fanout, and durable gateway state.
func TestMultiGatewayRooms(t *testing.T) {
	t.Parallel()
	root := newConfig().chatPool("chat", "prompt: ROOM-PROMPT").with(`
desk:
  access:
    users: {alice@x: admin, bob@x: operator}
    identities: {bob@x: ["discord:222", "slack:U222"]}
rooms:
  ops:
    pool: chat
    name: Ops Bridge
    reply_mode: mention
    prompt: "Coordinate ops across gateways."
    bindings:
      - gateway: discord
        channel: "111"
        label: "#ops"
        direction: bidirectional
        relay_humans: true
      - gateway: slack
        channel: "C222"
        label: "#ops-slack"
        direction: bidirectional
        relay_humans: true
      - gateway: alerts
        channel: "C999"
        label: "#alerts"
        direction: outbound
        relay_humans: false
`).root(t)
	c := startPool(t, root)
	ctx := t.Context()
	admin := c.Admin

	// 1. Declarative room and its 3 source=config bindings were reconciled into DB.
	var bindings []domain.RoomBinding
	require.NoError(t, admin.Call(ctx, rpc.MethodRoomBindingList, rpc.RoomBindingListParams{}, &bindings))
	require.Len(t, bindings, 3)
	roomID := bindings[0].Session
	require.NotEmpty(t, roomID)
	for _, b := range bindings {
		assert.Equal(t, roomID, b.Session)
		assert.Equal(t, domain.BindingSourceConfig, b.Source)
	}

	// 2. Only admins may configure rooms, room bindings, gateways, or gateway state.
	//    Non-admin operators (bob@x) are denied, while still able to list bindings and chat.
	bobCtx := rpc.WithActor(ctx, "desk:bob@x")
	require.ErrorIs(t, admin.Call(bobCtx, rpc.MethodRoomBindingPut, rpc.RoomBindingPutParams{
		Session: roomID, Gateway: "teams", Channel: "T444",
	}, nil), rpc.ErrForbidden)
	require.ErrorIs(t, admin.Call(bobCtx, rpc.MethodRoomBindingDelete, rpc.RoomBindingDeleteParams{
		Gateway: "discord", Channel: "111", Session: roomID,
	}, nil), rpc.ErrForbidden)
	require.ErrorIs(t, admin.Call(bobCtx, rpc.MethodGatewayPut, rpc.GatewayPutParams{
		Name: "teams", Kind: "teams",
	}, nil), rpc.ErrForbidden)
	require.ErrorIs(t, admin.Call(bobCtx, rpc.MethodGatewayStateSet, rpc.GatewayStateSetParams{
		Gateway: "discord", Scope: "channel:111", LastSeq: 1,
	}, nil), rpc.ErrForbidden)
	for _, action := range []rpc.ChatManageParams{
		{Action: "room", Pool: "chat", Name: "Blocked Room"},
		{Action: "mode", ID: roomID, ReplyMode: "always"},
		{Action: "prompt", ID: roomID, Prompt: "nope"},
		{Action: "rename", ID: roomID, Name: "Renamed"},
		{Action: "archive", ID: roomID},
		{Action: "bind", ID: roomID, Binding: &rpc.RoomBindingPutParams{Gateway: "teams", Channel: "T444"}},
		{Action: "unbind", ID: roomID, Binding: &rpc.RoomBindingPutParams{Gateway: "discord", Channel: "111"}},
	} {
		require.ErrorIs(t, admin.Call(bobCtx, rpc.MethodChatManage, action, nil), rpc.ErrForbidden, "operator must not run room action %s", action.Action)
	}
	var bobBindings []domain.RoomBinding
	require.NoError(t, admin.Call(bobCtx, rpc.MethodRoomBindingList, rpc.RoomBindingListParams{Session: roomID}, &bobBindings))
	assert.Len(t, bobBindings, 3, "operators can still read room bindings")

	// Admin (alice@x) dynamically binds a 4th gateway (teams) to the same room via RPC.
	var teamsBinding domain.RoomBinding
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:alice@x"), rpc.MethodRoomBindingPut, rpc.RoomBindingPutParams{
		Session: roomID, Gateway: "teams", Channel: "T444", Label: "Ops Teams",
	}, &teamsBinding))
	assert.Equal(t, domain.BindingSourceDynamic, teamsBinding.Source)

	// 3. Outbound-only binding rejects inbound sends.
	err := admin.Call(rpc.WithActor(ctx, "desk:bob@x"), rpc.MethodSessionSend, rpc.SessionSendParams{
		Gateway: "alerts", Channel: "C999", Text: "should fail",
	}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid)

	// 4. Open 3 gateway-filtered streams (discord, slack, alerts) + 1 unfiltered Desk stream.
	discordEv, slackEv, alertsEv, deskEv := &events{}, &events{}, &events{}, &events{}
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_, _ = c.Dial(root.AdminSocket()).Subscribe(subCtx, rpc.SessionSubscribeParams{ID: roomID, Gateway: "discord", Channel: "111"}, discordEv.add)
	}()
	go func() {
		_, _ = c.Dial(root.AdminSocket()).Subscribe(subCtx, rpc.SessionSubscribeParams{ID: roomID, Gateway: "slack", Channel: "C222"}, slackEv.add)
	}()
	go func() {
		_, _ = c.Dial(root.AdminSocket()).Subscribe(subCtx, rpc.SessionSubscribeParams{ID: roomID, Gateway: "alerts", Channel: "C999"}, alertsEv.add)
	}()
	go func() {
		_, _ = c.Dial(root.AdminSocket()).Subscribe(subCtx, rpc.SessionSubscribeParams{ID: roomID}, deskEv.add)
	}()
	require.Eventually(t, func() bool {
		return discordEv.has(rpc.EventState, "") && slackEv.has(rpc.EventState, "") &&
			alertsEv.has(rpc.EventState, "") && deskEv.has(rpc.EventState, "")
	}, controltest.DialWait, 10*time.Millisecond)

	// 5. Passive human message from Discord routes via Gateway+Channel:
	//    - Slack & Desk see it with Origin={gateway:discord, channel:111}
	//    - Discord does NOT echo it
	//    - Alerts (relay_humans=false) does NOT receive it
	var sent rpc.SessionSendResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "discord:222"), rpc.MethodSessionSend, rpc.SessionSendParams{
		Gateway: "discord", Channel: "111", Text: "checking deploy logs",
		Origin: &domain.MessageOrigin{Gateway: "discord", Channel: "111", MessageID: "d-1", Author: "bob", AuthorID: "discord:222"},
	}, &sent))
	assert.Equal(t, roomID, sent.Session)

	require.Eventually(t, func() bool {
		return slackEv.has(rpc.EventNote, "checking deploy logs") && deskEv.has(rpc.EventNote, "checking deploy logs")
	}, controltest.DialWait, 10*time.Millisecond)
	assert.False(t, discordEv.has(rpc.EventNote, "checking deploy logs"), "originating gateway must not receive its own echo")
	assert.False(t, alertsEv.has(rpc.EventNote, "checking deploy logs"), "relay_humans=false binding skips human chatter")

	// Verify origin metadata reached Slack subscriber.
	var sawOrigin *domain.MessageOrigin
	for _, ev := range slackEv.get() {
		if ev.Type == rpc.EventNote && len(ev.Messages) > 0 && ev.Messages[0].Text == "checking deploy logs" {
			sawOrigin = ev.Messages[0].Origin
		}
	}
	require.NotNil(t, sawOrigin)
	assert.Equal(t, "discord", sawOrigin.Gateway)
	assert.Equal(t, "111", sawOrigin.Channel)
	assert.Equal(t, "d-1", sawOrigin.MessageID)

	// 6. Worker passive note (non-human, Origin==nil) reaches ALL three gateways including alerts!
	var workerSent rpc.SessionSendResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "js-worker-1"), rpc.MethodSessionSend, rpc.SessionSendParams{
		ID: roomID, Text: "Release #77 deployed", NoReply: true,
	}, &workerSent))
	require.Eventually(t, func() bool {
		return discordEv.has(rpc.EventNote, "Release #77 deployed") &&
			slackEv.has(rpc.EventNote, "Release #77 deployed") &&
			alertsEv.has(rpc.EventNote, "Release #77 deployed")
	}, controltest.DialWait, 10*time.Millisecond)

	// 7. Triggering message from Slack wakes the agent; agent reply fans out to Discord, Slack, AND Alerts.
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "slack:U222"), rpc.MethodSessionSend, rpc.SessionSendParams{
		Gateway: "slack", Channel: "C222", Text: "@agent give status",
	}, nil))
	c.PassEventually(func() bool {
		return discordEv.has(rpc.EventText, "echo: ") &&
			slackEv.has(rpc.EventText, "echo: ") &&
			alertsEv.has(rpc.EventText, "echo: ") &&
			discordEv.has(rpc.EventTurnEnd, "end_turn")
	}, "agent reply fans out to all outbound/bidirectional gateways")

	// Discord gets Slack's triggering message on TurnStart (without re-delivering passive notes); Slack does not echo its own.
	assert.True(t, discordEv.has(rpc.EventTurnStart, ""), "discord receives triggering message from slack")
	assert.False(t, slackEv.has(rpc.EventTurnStart, ""), "slack suppresses its own triggering message echo")

	// 8. Register gateway and persist durable cursor state in DB.
	var gw domain.GatewayRecord
	require.NoError(t, admin.Call(ctx, rpc.MethodGatewayPut, rpc.GatewayPutParams{
		Name: "discord", Kind: "discord", Label: "Main Discord", Status: "connected", Seen: true,
	}, &gw))
	assert.Equal(t, "connected", gw.Status)

	var st domain.GatewayState
	require.NoError(t, admin.Call(ctx, rpc.MethodGatewayStateSet, rpc.GatewayStateSetParams{
		Gateway: "discord", Scope: "channel:111", Session: roomID, Channel: "111",
		LastSeq: 12, Data: json.RawMessage(`{"last_msg":"d-1"}`),
	}, &st))
	assert.Equal(t, int64(1), st.Revision)

	var gotState domain.GatewayState
	require.NoError(t, admin.Call(ctx, rpc.MethodGatewayStateGet, rpc.GatewayStateGetParams{
		Gateway: "discord", Scope: "channel:111",
	}, &gotState))
	assert.Equal(t, int64(12), gotState.LastSeq)
}
