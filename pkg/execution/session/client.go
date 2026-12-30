package session

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// OpenTool is a running tool call's title and what it acts on.
type OpenTool struct{ Title, Target, Intent string }

// Traffic is what the agent's callbacks have said during the current turn:
// its open tool calls and the tail of its text. It has its own lock, so
// ACP callbacks never wait on the runner's. The zero value is ready.
type Traffic struct {
	mu        sync.Mutex
	tools     map[acp.ToolCallId]OpenTool
	toolOrder []acp.ToolCallId
	said      strings.Builder // text since the last tool call started
	lastSaid  string          // newest non-empty text before that call
}

// saidMax is the text size at which Said keeps only its newest saidKeep bytes.
// saidKeep holds a whole final reply, which an attention chat records as
// its summary (JOB-237).
const (
	saidMax  = 16 << 10
	saidKeep = 8 << 10
)

// Reset starts a turn: no open tools, no text.
func (t *Traffic) Reset() {
	t.mu.Lock()
	t.said.Reset()
	t.lastSaid = ""
	t.tools, t.toolOrder = nil, nil
	t.mu.Unlock()
}

// Said is the tail of the agent's text since the last tool call started:
// narration before a tool call is dropped (JOB-237). When no text followed
// the last tool call, it is the newest text before it.
func (t *Traffic) Said() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.said.String(); strings.TrimSpace(s) != "" {
		return s
	}
	return t.lastSaid
}

// endSegment runs when a tool call starts: the text so far was narration,
// kept only until later text replaces it. The caller holds t.mu.
func (t *Traffic) endSegment() {
	// Whitespace alone is not a reply: keep the earlier text.
	if strings.TrimSpace(t.said.String()) == "" {
		t.said.Reset()
		return
	}
	t.lastSaid = t.said.String()
	t.said.Reset()
}

func (t *Traffic) say(s string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.said.WriteString(s)
	if all := t.said.String(); len(all) > saidMax { // only the tail is reported
		t.said.Reset()
		t.said.WriteString(all[len(all)-saidKeep:])
	}
}

// Track records a tool call's label and drops it once it completes or
// fails, so Running names the latest open call (JOB-54). Empty fields
// keep what an earlier frame said.
func (t *Traffic) Track(id acp.ToolCallId, o OpenTool, st acp.ToolCallStatus) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, known := t.tools[id]; !known {
		t.endSegment()
	}
	if st == acp.ToolCallStatusCompleted || st == acp.ToolCallStatusFailed {
		delete(t.tools, id)
		t.toolOrder = slices.DeleteFunc(t.toolOrder, func(x acp.ToolCallId) bool { return x == id })
		return
	}
	if t.tools == nil {
		t.tools = map[acp.ToolCallId]OpenTool{}
	}
	old, ok := t.tools[id]
	if !ok {
		t.toolOrder = append(t.toolOrder, id)
	}
	if o.Title == "" {
		o.Title = old.Title
	}
	if o.Target == "" {
		o.Target = old.Target
	}
	if o.Intent == "" {
		o.Intent = old.Intent
	}
	t.tools[id] = o
}

// Running is the latest open tool call, or zero.
func (t *Traffic) Running() OpenTool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if n := len(t.toolOrder); n > 0 {
		return t.tools[t.toolOrder[n-1]]
	}
	return OpenTool{}
}

// Client is the ACP client side the agent talks to. It auto-approves
// permission prompts: agents run unattended in their own slice and
// worktree. It holds no ticket, pool or store state.
type Client struct {
	// Traffic receives tool and text updates; nil drops them.
	Traffic *Traffic
	// TurnEnd is signalled without blocking when the host reports a turn
	// ended, including one that ended while no controller was attached.
	TurnEnd chan<- struct{}
	// Refuse reports whether a tool call of this kind is denied (a
	// read-only chat, #606); nil allows every call.
	Refuse func(kind *acp.ToolKind) bool
}

// RequestPermission answers a permission prompt with the first allow option, or a reject when Refuse denies the kind.
func (c *Client) RequestPermission(_ context.Context, p acp.RequestPermissionRequest) (acp.RequestPermissionResponse, error) {
	kinds := []acp.PermissionOptionKind{acp.PermissionOptionKindAllowAlways, acp.PermissionOptionKindAllowOnce}
	if c.Refuse != nil && c.Refuse(p.ToolCall.Kind) {
		// Once only: the same tool is allowed after the chat is writable.
		kinds = []acp.PermissionOptionKind{acp.PermissionOptionKindRejectOnce}
	}
	for _, kind := range kinds {
		for _, o := range p.Options {
			if o.Kind == kind {
				return acp.RequestPermissionResponse{Outcome: acp.NewRequestPermissionOutcomeSelected(o.OptionId)}, nil
			}
		}
	}
	return acp.RequestPermissionResponse{Outcome: acp.NewRequestPermissionOutcomeCancelled()}, nil
}

// toolInput is rawInput as JSON for rpc.ToolTarget; nil when absent.
func toolInput(v any) json.RawMessage {
	if v == nil {
		return nil
	}
	b, _ := json.Marshal(v)
	return b
}

func toolPaths(l []acp.ToolCallLocation) []string {
	var out []string
	for _, x := range l {
		out = append(out, x.Path)
	}
	return out
}

// SessionUpdate records tool calls and agent text in Traffic.
func (c *Client) SessionUpdate(_ context.Context, n acp.SessionNotification) error {
	if c.Traffic == nil {
		return nil
	}
	if tc := n.Update.ToolCall; tc != nil {
		in := toolInput(tc.RawInput)
		c.Traffic.Track(tc.ToolCallId, OpenTool{tc.Title, rpc.ToolTarget(in, toolPaths(tc.Locations)), rpc.ToolIntent(in)}, tc.Status)
	}
	if tu := n.Update.ToolCallUpdate; tu != nil {
		title := ""
		if tu.Title != nil {
			title = *tu.Title
		}
		var st acp.ToolCallStatus
		if tu.Status != nil {
			st = *tu.Status
		}
		in := toolInput(tu.RawInput)
		c.Traffic.Track(tu.ToolCallId, OpenTool{title, rpc.ToolTarget(in, toolPaths(tu.Locations)), rpc.ToolIntent(in)}, st)
	}
	if m := n.Update.AgentMessageChunk; m != nil && m.Content.Text != nil {
		c.Traffic.say(m.Content.Text.Text)
	}
	return nil
}

// HandleExtensionMethod signals TurnEnd on the host's turn-end frame.
func (c *Client) HandleExtensionMethod(_ context.Context, method string, _ json.RawMessage) (any, error) {
	if method == host.MethodTurnEnd {
		select {
		case c.TurnEnd <- struct{}{}:
		default:
		}
		return nil, nil
	}
	return nil, acp.NewMethodNotFound(method)
}

var errUnsupported = acp.NewMethodNotFound("not supported by jobshop")

// ReadTextFile is refused: the agent reads files itself.
func (c *Client) ReadTextFile(context.Context, acp.ReadTextFileRequest) (acp.ReadTextFileResponse, error) {
	return acp.ReadTextFileResponse{}, errUnsupported
}

// WriteTextFile is refused: the agent writes files itself.
func (c *Client) WriteTextFile(context.Context, acp.WriteTextFileRequest) (acp.WriteTextFileResponse, error) {
	return acp.WriteTextFileResponse{}, errUnsupported
}

// CreateTerminal is refused: the agent runs commands itself.
func (c *Client) CreateTerminal(context.Context, acp.CreateTerminalRequest) (acp.CreateTerminalResponse, error) {
	return acp.CreateTerminalResponse{}, errUnsupported
}

// KillTerminal is refused: terminals are not offered.
func (c *Client) KillTerminal(context.Context, acp.KillTerminalRequest) (acp.KillTerminalResponse, error) {
	return acp.KillTerminalResponse{}, errUnsupported
}

// TerminalOutput is refused: terminals are not offered.
func (c *Client) TerminalOutput(context.Context, acp.TerminalOutputRequest) (acp.TerminalOutputResponse, error) {
	return acp.TerminalOutputResponse{}, errUnsupported
}

// ReleaseTerminal is refused: terminals are not offered.
func (c *Client) ReleaseTerminal(context.Context, acp.ReleaseTerminalRequest) (acp.ReleaseTerminalResponse, error) {
	return acp.ReleaseTerminalResponse{}, errUnsupported
}

// WaitForTerminalExit is refused: terminals are not offered.
func (c *Client) WaitForTerminalExit(context.Context, acp.WaitForTerminalExitRequest) (acp.WaitForTerminalExitResponse, error) {
	return acp.WaitForTerminalExitResponse{}, errUnsupported
}

// connectWait is how long Connect polls a host that is not listening yet.
const connectWait = 15 * time.Second

// Connect dials the host in dir and returns its connection, reader and
// welcome. It polls while a new host starts and stops early when the host
// recorded a failed spawn or exited.
func Connect(ctx context.Context, dir string) (net.Conn, *bufio.Reader, host.Welcome, error) {
	deadline := time.Now().Add(connectWait)
	// A new host listens within milliseconds: poll quickly at first, then
	// back off to the old 100ms.
	wait := 5 * time.Millisecond
	for {
		nc, br, wel, err := host.Connect(ctx, dir)
		if err == nil {
			return nc, br, wel, nil
		}
		// The host wrote exit.json with spawn_failed and is gone:
		// retrying until the deadline would only hide why (acphost#100).
		var se *host.SpawnError
		if errors.As(err, &se) {
			return nil, nil, wel, fmt.Errorf("connect to host: %w", err)
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, nil, wel, fmt.Errorf("connect to host: %w", err)
		}
		if ex, exited := host.ReadExit(dir); exited && !HostAlive(dir) {
			return nil, nil, wel, fmt.Errorf("host exited: %s", ex.Reason)
		}
		time.Sleep(wait)
		wait = min(2*wait, 100*time.Millisecond)
	}
}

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
