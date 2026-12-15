package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"

	acp "github.com/coder/acp-go-sdk"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Attach starts ACP after installing the host connection logger.
func Attach(client *Client, nc net.Conn, rd io.Reader, log *slog.Logger) *acp.ClientSideConnection {
	gate := rpc.NewGate(rd)
	conn := acp.NewClientSideConnection(client, nc, gate)
	// The ACP library logs without our ctx: name the session here.
	conn.SetLogger(rpc.QuietLogger(log))
	gate.Open()
	return conn
}

// WatchConnection ties the runner context to the connection, not a single turn.
func WatchConnection(parent context.Context, nc net.Conn, conn *acp.ClientSideConnection) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	// Stopping the controller closes the connection rather than cancelling
	// requests: a cancelled request makes the SDK send session/cancel, which
	// would end a turn that should keep running in the host.
	stopClose := context.AfterFunc(ctx, func() { _ = nc.Close() })
	go func() {
		select {
		case <-conn.Done():
			cancel()
		case <-ctx.Done():
		}
	}()

	return ctx, func() { stopClose(); cancel() }
}

// Initialize reuses an adopted host's handshake instead of initializing twice.
func Initialize(ctx context.Context, conn *acp.ClientSideConnection, cached json.RawMessage) (acp.InitializeResponse, error) {
	if cached != nil {
		var init acp.InitializeResponse
		err := json.Unmarshal(cached, &init)
		return init, err
	}
	init, err := conn.Initialize(ctx, acp.InitializeRequest{
		ProtocolVersion: acp.ProtocolVersionNumber,
		ClientInfo:      &acp.Implementation{Name: "jobshop", Version: "1"},
	})
	if err != nil {
		return init, fmt.Errorf("initialize: %w", err)
	}
	return init, nil
}

// Advertised lists the config option ids in an ACP configOptions list and
// their current values.
func Advertised(opts []acp.SessionConfigOption) ([]string, map[string]string) {
	ids := []string{}
	cur := map[string]string{}
	for _, o := range opts {
		switch {
		case o.Select != nil:
			ids = append(ids, string(o.Select.Id))
			cur[string(o.Select.Id)] = string(o.Select.CurrentValue)
		case o.Boolean != nil:
			ids = append(ids, string(o.Boolean.Id))
			cur[string(o.Boolean.Id)] = fmt.Sprint(o.Boolean.CurrentValue)
		}
	}
	slices.Sort(ids)
	return ids, cur
}

// SetOption retries a refused option once and reports the agent's message.
func SetOption(ctx context.Context, conn *acp.ClientSideConnection, sid acp.SessionId, id, v string, log *slog.Logger) (acp.SetSessionConfigOptionResponse, error) {
	var err error
	req := acp.SetSessionConfigOptionRequest{ValueId: &acp.SetSessionConfigOptionValueId{
		SessionId: sid, ConfigId: acp.SessionConfigId(id), Value: acp.SessionConfigValueId(v),
	}}
	var res acp.SetSessionConfigOptionResponse
	for attempt := range 2 {
		res, err = conn.SetSessionConfigOption(ctx, req)
		if err == nil || ctx.Err() != nil {
			break
		}
		log.WarnContext(ctx, "set config option failed", "option", id, "value", v, "attempt", attempt+1, "err", err)
	}
	if err != nil {
		return res, fmt.Errorf("set %s=%s: %s", id, v, agentMessage(err))
	}
	return res, nil
}

// agentMessage is an ACP error's message and data, for the session's
// close comment.
func agentMessage(err error) string {
	var re *acp.RequestError
	if errors.As(err, &re) {
		if re.Data != nil {
			return strings.TrimSpace(fmt.Sprint(re.Message, " ", re.Data))
		}
		return re.Message
	}
	return err.Error()
}
