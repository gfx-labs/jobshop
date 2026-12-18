package conversation_test

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func openTestStore(t *testing.T) *sqlite.Store {
	t.Helper()
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "jobshop.db"), sqlite.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func boolPtr(v bool) *bool { return &v }

func TestRoomBindingsCRUDAndUniqueness(t *testing.T) {
	ctx := t.Context()
	st := openTestStore(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	// Bind two gateways (discord + slack) to the same room session.
	b1, err := conversation.UpsertBinding(ctx, st, domain.RoomBinding{
		Gateway: "discord", Channel: "111", Session: "room-1", Label: "#ops",
		Meta: map[string]string{"guild_id": "g1"}, CreatedBy: "desk:alice",
	}, now, false)
	require.NoError(t, err)
	assert.Equal(t, domain.BindingBidirectional, b1.Direction)
	assert.True(t, b1.RelaysHumans())

	b2, err := conversation.UpsertBinding(ctx, st, domain.RoomBinding{
		Gateway: "slack", Channel: "C222", Session: "room-1", Label: "#ops-slack",
		Direction: domain.BindingOutbound, RelayHumans: boolPtr(false), CreatedBy: "desk:alice",
	}, now, false)
	require.NoError(t, err)
	assert.Equal(t, domain.BindingOutbound, b2.Direction)
	assert.False(t, b2.RelaysHumans())

	// Binding the same (gateway, channel) to a different room fails with ErrConflict.
	_, err = conversation.UpsertBinding(ctx, st, domain.RoomBinding{
		Gateway: "discord", Channel: "111", Session: "room-2",
	}, now.Add(time.Minute), false)
	require.ErrorIs(t, err, domain.ErrConflict)

	// Updating the same binding on the same room succeeds and preserves CreatedAt/CreatedBy.
	b1Up, err := conversation.UpsertBinding(ctx, st, domain.RoomBinding{
		Gateway: "discord", Channel: "111", Session: "room-1", Label: "#ops-renamed",
		Direction: domain.BindingInbound,
	}, now.Add(2*time.Minute), false)
	require.NoError(t, err)
	assert.Equal(t, "#ops-renamed", b1Up.Label)
	assert.Equal(t, domain.BindingInbound, b1Up.Direction)
	assert.Equal(t, now, b1Up.CreatedAt)
	assert.Equal(t, "desk:alice", b1Up.CreatedBy)

	// List by session and by gateway.
	byRoom, err := conversation.ListBindings(ctx, st, "room-1", "", "", "")
	require.NoError(t, err)
	assert.Len(t, byRoom, 2)

	byGw, err := conversation.ListBindings(ctx, st, "", "slack", "", "")
	require.NoError(t, err)
	require.Len(t, byGw, 1)
	assert.Equal(t, "C222", byGw[0].Channel)

	// GetBindingByKey resolves "<gateway>:<channel>".
	got, ok, err := conversation.GetBindingByKey(ctx, st, "discord:111")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "room-1", got.Session)

	// Delete with mismatched session guard fails; matching session succeeds.
	_, err = conversation.DeleteBinding(ctx, st, "discord", "111", "room-other")
	require.ErrorIs(t, err, domain.ErrConflict)

	removed, err := conversation.DeleteBinding(ctx, st, "discord", "111", "room-1")
	require.NoError(t, err)
	assert.True(t, removed)

	// DeleteSessionBindings removes remaining bindings for the room.
	n, err := conversation.DeleteSessionBindings(ctx, st, "room-1")
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestGatewaysAndStatePersistence(t *testing.T) {
	ctx := t.Context()
	st := openTestStore(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	gw, err := conversation.UpsertGateway(ctx, st, rpc.GatewayPutParams{
		Name: "discord-prod", Kind: "discord", Label: "GFX Discord",
		Config: json.RawMessage(`{"guild_id":"999"}`), Status: "connected", Seen: true,
	}, "desk:alice", now)
	require.NoError(t, err)
	assert.True(t, gw.Enabled)
	assert.Equal(t, "connected", gw.Status)
	assert.Equal(t, now, gw.LastSeenAt)

	// Partial update preserves config and label when omitted.
	gw2, err := conversation.UpsertGateway(ctx, st, rpc.GatewayPutParams{
		Name: "discord-prod", Kind: "discord", Status: "degraded", Error: "rate limited",
	}, "discord-bot", now.Add(time.Minute))
	require.NoError(t, err)
	assert.Equal(t, "GFX Discord", gw2.Label)
	assert.JSONEq(t, `{"guild_id":"999"}`, string(gw2.Config))
	assert.Equal(t, "degraded", gw2.Status)

	list, err := conversation.ListGateways(ctx, st, "discord")
	require.NoError(t, err)
	require.Len(t, list, 1)

	// Durable gateway state with optimistic revision check.
	s1, err := conversation.SetGatewayState(ctx, st, rpc.GatewayStateSetParams{
		Gateway: "discord-prod", Scope: "channel:111", Session: "room-1", Channel: "111",
		LastSeq: 42, Cursor: "m-10", Data: json.RawMessage(`{"thread_map":{"t1":"d-99"}}`),
	}, now)
	require.NoError(t, err)
	assert.Equal(t, int64(1), s1.Revision)

	// Stale revision fails with ErrConflict.
	_, err = conversation.SetGatewayState(ctx, st, rpc.GatewayStateSetParams{
		Gateway: "discord-prod", Scope: "channel:111", LastSeq: 43, IfRevision: 99,
	}, now.Add(time.Second))
	require.ErrorIs(t, err, domain.ErrConflict)

	// Matching revision advances cleanly.
	s2, err := conversation.SetGatewayState(ctx, st, rpc.GatewayStateSetParams{
		Gateway: "discord-prod", Scope: "channel:111", Session: "room-1", Channel: "111",
		LastSeq: 43, IfRevision: s1.Revision,
	}, now.Add(2*time.Second))
	require.NoError(t, err)
	assert.Equal(t, int64(2), s2.Revision)
	assert.Equal(t, int64(43), s2.LastSeq)

	got, err := conversation.GetGatewayState(ctx, st, "discord-prod", "channel:111")
	require.NoError(t, err)
	assert.Equal(t, int64(43), got.LastSeq)
	assert.Equal(t, int64(2), got.Revision)
}

func TestFilterGatewayEvent(t *testing.T) {
	discord := domain.RoomBinding{Gateway: "discord", Channel: "111", Direction: domain.BindingBidirectional}
	slack := domain.RoomBinding{Gateway: "slack", Channel: "C222", Direction: domain.BindingBidirectional}
	alerts := domain.RoomBinding{Gateway: "alerts", Channel: "C999", Direction: domain.BindingOutbound, RelayHumans: boolPtr(false)}
	ingestOnly := domain.RoomBinding{Gateway: "ingest", Channel: "I1", Direction: domain.BindingInbound}

	// 1. Human passive note from Discord:
	//    - suppressed on Discord (loop prevention)
	//    - forwarded to Slack (relay_humans=true)
	//    - suppressed on Alerts (relay_humans=false)
	//    - suppressed on ingestOnly (direction=inbound)
	discordNote := rpc.SessionEvent{
		Type: rpc.EventNote, Text: "hello from discord",
		Messages: []rpc.PromptMessage{{
			ID: "m1", From: "desk:alice", Text: "hello from discord", Passive: true,
			Origin: &domain.MessageOrigin{Gateway: "discord", Channel: "111", Author: "alice"},
		}},
	}
	_, ok := conversation.FilterGatewayEvent(discord, discordNote)
	assert.False(t, ok, "discord must not echo its own message")

	ev, ok := conversation.FilterGatewayEvent(slack, discordNote)
	require.True(t, ok, "slack receives cross-gateway human message")
	require.Len(t, ev.Messages, 1)
	assert.Equal(t, "discord", ev.Messages[0].Origin.Gateway)

	_, ok = conversation.FilterGatewayEvent(alerts, discordNote)
	assert.False(t, ok, "alerts with relay_humans=false skips human messages")

	_, ok = conversation.FilterGatewayEvent(ingestOnly, discordNote)
	assert.False(t, ok, "inbound-only binding suppresses outbound events")

	// 2. Worker passive note (Origin==nil, non-desk actor): reaches ALL outbound/bidirectional gateways including alerts!
	workerNote := rpc.SessionEvent{
		Type: rpc.EventNote, Text: "Run #99 passed",
		Messages: []rpc.PromptMessage{{ID: "m2", From: "js-w1", Text: "Run #99 passed", Passive: true}},
	}
	for _, b := range []domain.RoomBinding{discord, slack, alerts} {
		_, ok := conversation.FilterGatewayEvent(b, workerNote)
		assert.True(t, ok, "worker passive note must reach %s", b.Key())
	}

	// 3. TurnStart with previously-sent passive note + new triggering message from Discord:
	//    - Discord sees neither (m1 passive, m3 self-origin)
	//    - Slack sees only m3 (m1 already broadcast as EventNote)
	//    - Agent EventText reaches Discord, Slack, and Alerts
	turnStart := rpc.SessionEvent{
		Type: rpc.EventTurnStart,
		Messages: []rpc.PromptMessage{
			{ID: "m1", From: "desk:alice", Text: "earlier", Passive: true, Origin: &domain.MessageOrigin{Gateway: "discord", Channel: "111"}},
			{ID: "m3", From: "desk:bob", Text: "@agent status?", Origin: &domain.MessageOrigin{Gateway: "discord", Channel: "111"}},
		},
	}
	_, ok = conversation.FilterGatewayEvent(discord, turnStart)
	assert.False(t, ok)

	slackTurn, ok := conversation.FilterGatewayEvent(slack, turnStart)
	require.True(t, ok)
	require.Len(t, slackTurn.Messages, 1)
	assert.Equal(t, "m3", slackTurn.Messages[0].ID)

	agentText := rpc.SessionEvent{Type: rpc.EventText, Text: "All green."}
	for _, b := range []domain.RoomBinding{discord, slack, alerts} {
		_, ok := conversation.FilterGatewayEvent(b, agentText)
		assert.True(t, ok, "agent reply must reach %s", b.Key())
	}
	_, ok = conversation.FilterGatewayEvent(ingestOnly, agentText)
	assert.False(t, ok)
}
