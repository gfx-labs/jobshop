package desk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	webpush "github.com/SherClockHolmes/webpush-go"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	deskv1 "github.com/gfx-labs/jobshop/pkg/transport/desk/gen/jobshop/desk/v1"
	"github.com/gfx-labs/jobshop/pkg/transport/desk/gen/jobshop/desk/v1/deskv1connect"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const deskAPIVersion = "jobshop.desk.v1"

// connectHandler serves jobshop.desk.v1.DeskService over ConnectRPC, sharing
// the controller client, auth/CSRF middleware, and view assembly with Server.
type connectHandler struct {
	s *Server
}

var _ deskv1connect.DeskServiceHandler = (*connectHandler)(nil)

func connectError(err error) error {
	if err == nil {
		return nil
	}
	var ce *connect.Error
	if errors.As(err, &ce) {
		return err
	}
	switch {
	case errors.Is(err, errBadRequest), errors.Is(err, domain.ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, errForbidden), errors.Is(err, rpc.ErrForbidden):
		return connect.NewError(connect.CodePermissionDenied, err)
	case errors.Is(err, domain.ErrNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, domain.ErrConflict), errors.Is(err, domain.ErrAlreadyExist), errors.Is(err, domain.ErrClosed):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}

// syntheticRequest builds a minimal *http.Request carrying ctx and the
// request's Host header so existing Server helpers (referenceContext, embeds,
// traceView, etc.) work identically under ConnectRPC.
func syntheticRequest(ctx context.Context, host string) *http.Request {
	r := (&http.Request{URL: &url.URL{Path: "/"}, Header: make(http.Header)}).WithContext(ctx)
	r.Host = host
	return r
}

func (h *connectHandler) GetWhoami(ctx context.Context, _ *connect.Request[deskv1.GetWhoamiRequest]) (*connect.Response[deskv1.GetWhoamiResponse], error) {
	u := userFrom(ctx)
	res := &deskv1.GetWhoamiResponse{
		User:       u,
		ApiVersion: deskAPIVersion,
	}
	var w rpc.Whoami
	if err := h.s.ctl.Call(ctx, rpc.MethodWhoami, struct{}{}, &w); err == nil {
		res.ChatPools = w.ChatPools
		if u != "" {
			res.Role = w.Role
			res.Projects = w.Projects
			res.Tags = w.Tags
		}
	} else if u != "" {
		return nil, connectError(err)
	}
	if len(res.ChatPools) == 0 && h.s.cfg.ChatPool != "" {
		res.ChatPools = []string{h.s.cfg.ChatPool}
	}
	return connect.NewResponse(res), nil
}

func (h *connectHandler) ListEmbeds(ctx context.Context, req *connect.Request[deskv1.ListEmbedsRequest]) (*connect.Response[deskv1.ListEmbedsResponse], error) {
	list, err := h.s.embeds(syntheticRequest(ctx, req.Header().Get("Host")))
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(toProtoEmbeds(list)), nil
}

func (h *connectHandler) GetFocus(ctx context.Context, _ *connect.Request[deskv1.GetFocusRequest]) (*connect.Response[deskv1.GetFocusResponse], error) {
	at := h.s.attn.load().Focus[focusUser(syntheticRequest(ctx, ""))]
	res := &deskv1.GetFocusResponse{}
	if !at.IsZero() {
		res.LastFocus = timestamppb.New(at)
	}
	return connect.NewResponse(res), nil
}

func (h *connectHandler) SetFocus(ctx context.Context, _ *connect.Request[deskv1.SetFocusRequest]) (*connect.Response[deskv1.SetFocusResponse], error) {
	at := time.Now().UTC()
	user := focusUser(syntheticRequest(ctx, ""))
	err := h.s.attn.update(func(st *attentionState) {
		if st.Focus == nil {
			st.Focus = map[string]time.Time{}
		}
		st.Focus[user] = at
	})
	if err != nil {
		return nil, connectError(fmt.Errorf("save focus: %w", err))
	}
	return connect.NewResponse(&deskv1.SetFocusResponse{LastFocus: timestamppb.New(at)}), nil
}

func (h *connectHandler) ListChats(ctx context.Context, _ *connect.Request[deskv1.ListChatsRequest]) (*connect.Response[deskv1.ListChatsResponse], error) {
	res, err := h.listChatsProto(ctx)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(res), nil
}

func (h *connectHandler) listChatsProto(ctx context.Context) (*deskv1.ListChatsResponse, error) {
	raw, err := h.s.chatList(syntheticRequest(ctx, ""))
	if err != nil {
		return nil, err
	}
	m, _ := raw.(map[string]any)
	defaultPool, _ := m["pool"].(string)
	pools, _ := m["pools"].([]string)
	sessions, _ := m["sessions"].([]ChatSession)
	out := &deskv1.ListChatsResponse{
		DefaultPool: defaultPool,
		Pools:       pools,
		Sessions:    make([]*deskv1.ChatSession, 0, len(sessions)),
	}
	for _, cs := range sessions {
		out.Sessions = append(out.Sessions, toProtoChatSession(cs))
	}
	return out, nil
}

func (h *connectHandler) SendChat(ctx context.Context, req *connect.Request[deskv1.SendChatRequest]) (*connect.Response[deskv1.SendChatResponse], error) {
	msg := req.Msg
	if (strings.TrimSpace(msg.Text) == "" && len(msg.Attachments) == 0) || len(msg.Text) > maxChatText {
		return nil, connectError(fmt.Errorf("%w: text must be 1 to %d bytes", errBadRequest, maxChatText))
	}
	r := syntheticRequest(ctx, req.Header().Get("Host"))
	refCtx, err := h.s.referenceContext(r, msg.Refs)
	if err != nil {
		return nil, connectError(err)
	}
	p := rpc.SessionSendParams{
		Text:        msg.Text,
		Interrupt:   msg.Interrupt,
		NoReply:     msg.NoReply,
		Reply:       msg.Reply,
		Context:     refCtx,
		Attachments: fromProtoAttachments(msg.Attachments),
		Origin:      fromProtoOrigin(msg.Origin),
	}
	switch {
	case msg.Gateway != "" && msg.Channel != "" && msg.Session == "" && msg.Key == "":
		p.Gateway, p.Channel = msg.Gateway, msg.Channel
	case msg.Session != "" && msg.Key != "":
		shown, err := rpc.Call[rpc.ShowResult](ctx, h.s.ctl, rpc.MethodTicketShow, rpc.IDParams{ID: msg.Session})
		if err != nil {
			return nil, connectError(err)
		}
		fields, err := domain.DecodeFields[domain.SessionFields](shown.Ticket)
		if err != nil || shown.Ticket.Kind != domain.KindSession || fields.Key != msg.Key || !conversation.ManagedSession(fields) {
			return nil, connectError(fmt.Errorf("%w: session is not the selected managed chat", errBadRequest))
		}
		p.ID = msg.Session
	case msg.Session != "" && msg.Key == "":
		p.ID, p.Attach = msg.Session, true
	case msg.Key != "" && msg.Session == "":
		pool, err := h.s.keyPool(r, msg.Key)
		if err != nil {
			return nil, connectError(err)
		}
		p.Pool, p.Key = pool, msg.Key
	default:
		return nil, connectError(fmt.Errorf("%w: give session or key", errBadRequest))
	}
	sent, err := rpc.Call[rpc.SessionSendResult](ctx, h.s.ctl, rpc.MethodSessionSend, p)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.SendChatResponse{
		Session:   sent.Session,
		MessageId: sent.Message.ID,
		Started:   sent.Started,
	}), nil
}

func (h *connectHandler) CancelChat(ctx context.Context, req *connect.Request[deskv1.CancelChatRequest]) (*connect.Response[deskv1.CancelChatResponse], error) {
	if req.Msg.Session == "" {
		return nil, connectError(fmt.Errorf("%w: session is required", errBadRequest))
	}
	res, err := rpc.Call[rpc.SessionCancelResult](ctx, h.s.ctl, rpc.MethodSessionCancel, rpc.IDParams{ID: req.Msg.Session})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.CancelChatResponse{Id: res.ID, Cancelled: res.Cancelled}), nil
}

func (h *connectHandler) ManageChat(ctx context.Context, req *connect.Request[deskv1.ManageChatRequest]) (*connect.Response[deskv1.ManageChatResponse], error) {
	msg := req.Msg
	r := syntheticRequest(ctx, req.Header().Get("Host"))
	refCtx, err := h.s.referenceContext(r, msg.Refs)
	if err != nil {
		return nil, connectError(err)
	}
	p := rpc.ChatManageParams{
		Action:        msg.Action,
		ID:            msg.Id,
		Pool:          msg.Pool,
		Key:           msg.Key,
		Name:          msg.Name,
		Text:          msg.Text,
		Context:       msg.Context + refCtx,
		Prompt:        msg.Prompt,
		ReplyMode:     msg.ReplyMode,
		ParentSession: msg.ParentSession,
		RootSeq:       msg.RootSeq,
		RootMessage:   msg.RootMessage,
		Attachments:   fromProtoAttachments(msg.Attachments),
		Binding:       fromProtoBindingInput(msg.Id, msg.Binding),
		Bindings:      fromProtoBindingInputs(msg.Id, msg.Bindings),
	}
	if p.Pool == "" && p.Action != conversation.ActionThread && h.s.cfg.ChatPool != "" {
		p.Pool = h.s.cfg.ChatPool
		var who rpc.Whoami
		if err := h.s.ctl.Call(ctx, rpc.MethodWhoami, struct{}{}, &who); err == nil && len(who.ChatPools) > 0 {
			if !slices.Contains(who.ChatPools, p.Pool) {
				p.Pool = who.ChatPools[0]
			}
		}
	}
	info, err := rpc.Call[rpc.SessionInfo](ctx, h.s.ctl, rpc.MethodChatManage, p)
	if err != nil {
		return nil, connectError(err)
	}
	raw, _ := json.Marshal(info)
	pbSess := sessionInfoToProtoChat(info)
	var bs []domain.RoomBinding
	if info.ID != "" && h.s.ctl.Call(ctx, rpc.MethodRoomBindingList, rpc.RoomBindingListParams{Session: info.ID}, &bs) == nil {
		for _, b := range bs {
			pbSess.Bindings = append(pbSess.Bindings, toProtoRoomBinding(b))
		}
	}
	return connect.NewResponse(&deskv1.ManageChatResponse{
		Session:         pbSess,
		SessionInfoJson: raw,
	}), nil
}

func (h *connectHandler) ListSessionEvents(ctx context.Context, req *connect.Request[deskv1.ListSessionEventsRequest]) (*connect.Response[deskv1.ListSessionEventsResponse], error) {
	before := req.Msg.Before
	if before <= 1 {
		return nil, connectError(fmt.Errorf("%w: before must be a seq > 1", errBadRequest))
	}
	limit := int(req.Msg.Limit)
	if limit <= 0 {
		limit = 400
	}
	limit = min(limit, maxOlderFrames)
	since := max(before-1-int64(limit), 0)
	p := rpc.SessionJournalParams{ID: req.Msg.Id, SinceSeq: since, Limit: int(before - 1 - since)}
	page, err := rpc.Call[rpc.SessionJournalResult](ctx, h.s.ctl, rpc.MethodSessionJournal, p)
	if err != nil {
		return nil, connectError(err)
	}
	out := &deskv1.ListSessionEventsResponse{First: since + 1}
	var dec rpc.EventDecoder
	for _, f := range page.Frames {
		if f.Seq >= before {
			break
		}
		if ev, ok := dec.Decode(f.Seq, f.T, f.From, f.Msg); ok {
			ev.Session = p.ID
			out.Events = append(out.Events, toProtoSessionEvent(ev))
		}
	}
	return connect.NewResponse(out), nil
}

func (h *connectHandler) GetSessionJournal(ctx context.Context, req *connect.Request[deskv1.GetSessionJournalRequest]) (*connect.Response[deskv1.GetSessionJournalResponse], error) {
	p := rpc.SessionJournalParams{ID: req.Msg.Id, SinceSeq: req.Msg.SinceSeq, Limit: int(req.Msg.Limit)}
	res, err := rpc.Call[rpc.SessionJournalResult](ctx, h.s.ctl, rpc.MethodSessionJournal, p)
	if err != nil {
		return nil, connectError(err)
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.GetSessionJournalResponse{JournalJson: raw}), nil
}

func (h *connectHandler) StreamSession(ctx context.Context, req *connect.Request[deskv1.StreamSessionRequest], stream *connect.ServerStream[deskv1.StreamSessionResponse]) error {
	tail := req.Msg.Tail
	if tail <= 0 && req.Msg.SinceSeq == 0 {
		tail = 200
	}
	var mu sync.Mutex
	closed := false
	defer func() {
		mu.Lock()
		closed = true
		mu.Unlock()
	}()
	send := func(m *deskv1.StreamSessionResponse) error {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return nil
		}
		return stream.Send(m)
	}
	var sendErr error
	res, err := h.s.ctl.Subscribe(ctx, rpc.SessionSubscribeParams{
		ID:       req.Msg.Id,
		SinceSeq: req.Msg.SinceSeq,
		Tail:     tail,
		Gateway:  req.Msg.Gateway,
		Channel:  req.Msg.Channel,
	}, func(ev rpc.SessionEvent) {
		if err := send(&deskv1.StreamSessionResponse{
			Payload: &deskv1.StreamSessionResponse_Event{Event: toProtoSessionEvent(ev)},
		}); err != nil && sendErr == nil {
			sendErr = err
		}
	})
	if sendErr != nil {
		return sendErr
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return connectError(err)
	}
	return send(&deskv1.StreamSessionResponse{
		Payload: &deskv1.StreamSessionResponse_End{
			End: &deskv1.StreamSessionEnd{Seq: res.Seq, Closed: res.Closed, Resolution: res.Resolution},
		},
	})
}

func (h *connectHandler) StreamLive(ctx context.Context, req *connect.Request[deskv1.StreamLiveRequest], stream *connect.ServerStream[deskv1.StreamLiveResponse]) error {
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()
	dirty := make(chan struct{}, 1)
	direct := make(chan rpc.Event, 64)
	done := make(chan error, 1)
	go func() {
		_, err := h.s.ctl.Events(subCtx, rpc.EventsSubscribeParams{}, func(ev rpc.Event) {
			if ev.Kind == rpc.EventKindDesk || ev.Kind == rpc.EventKindSystem {
				select {
				case direct <- ev:
				case <-subCtx.Done():
				}
				return
			}
			select {
			case dirty <- struct{}{}:
			default:
			}
		})
		done <- err
	}()
	host := req.Header().Get("Host")
	last := map[string][]byte{}
	sendSnapshot := func() error {
		queryCtx, stop := context.WithTimeout(subCtx, 30*time.Second)
		defer stop()
		r := syntheticRequest(queryCtx, host)
		q := r.URL.Query()
		if req.Msg.Inspect != "" {
			q.Set("inspect", req.Msg.Inspect)
		}
		if req.Msg.Timeline {
			q.Set("timeline", "1")
		}
		if req.Msg.Audit != "" {
			q.Set("audit", req.Msg.Audit)
		}
		r.URL.RawQuery = q.Encode()

		sendJSON := func(name string, read func(*http.Request) (any, error), wrap func([]byte) *deskv1.StreamLiveResponse) error {
			val, err := read(r)
			if errors.Is(err, rpc.ErrForbidden) {
				return nil
			}
			if err != nil {
				return err
			}
			data, err := json.Marshal(val)
			if err != nil {
				return err
			}
			if !bytes.Equal(last[name], data) {
				if err := stream.Send(wrap(data)); err != nil {
					return err
				}
				last[name] = data
			}
			return nil
		}

		if att, err := h.listAttentionProto(queryCtx); err == nil {
			if data, _ := json.Marshal(att); !bytes.Equal(last["attention"], data) {
				if err := stream.Send(&deskv1.StreamLiveResponse{
					Payload: &deskv1.StreamLiveResponse_Attention{Attention: att},
				}); err != nil {
					return err
				}
				last["attention"] = data
			}
		} else if !errors.Is(err, rpc.ErrForbidden) {
			return err
		}

		if err := sendJSON("overview", h.s.overview, func(b []byte) *deskv1.StreamLiveResponse {
			return &deskv1.StreamLiveResponse{Payload: &deskv1.StreamLiveResponse_OverviewJson{OverviewJson: b}}
		}); err != nil {
			return err
		}
		if err := sendJSON("system", h.s.systemView, func(b []byte) *deskv1.StreamLiveResponse {
			return &deskv1.StreamLiveResponse{Payload: &deskv1.StreamLiveResponse_SystemJson{SystemJson: b}}
		}); err != nil {
			return err
		}

		if chats, err := h.listChatsProto(queryCtx); err == nil {
			if data, _ := json.Marshal(chats); !bytes.Equal(last["chats"], data) {
				if err := stream.Send(&deskv1.StreamLiveResponse{
					Payload: &deskv1.StreamLiveResponse_Chats{Chats: chats},
				}); err != nil {
					return err
				}
				last["chats"] = data
			}
		} else if !errors.Is(err, rpc.ErrForbidden) {
			return err
		}

		if err := sendJSON("improvements", h.s.improvements, func(b []byte) *deskv1.StreamLiveResponse {
			return &deskv1.StreamLiveResponse{Payload: &deskv1.StreamLiveResponse_ImprovementsJson{ImprovementsJson: b}}
		}); err != nil {
			return err
		}
		if embeds, err := h.s.embeds(r); err == nil {
			pb := toProtoEmbeds(embeds)
			if data, _ := json.Marshal(pb); !bytes.Equal(last["embeds"], data) {
				if err := stream.Send(&deskv1.StreamLiveResponse{
					Payload: &deskv1.StreamLiveResponse_Embeds{Embeds: pb},
				}); err != nil {
					return err
				}
				last["embeds"] = data
			}
		} else if !errors.Is(err, rpc.ErrForbidden) {
			return err
		}

		if req.Msg.TraceRef != "" {
			if err := sendJSON("trace", func(request *http.Request) (any, error) {
				request.SetPathValue("ref", req.Msg.TraceRef)
				val, err := h.s.traceView(request)
				if err != nil {
					return map[string]string{"error": err.Error()}, nil
				}
				return val, nil
			}, func(b []byte) *deskv1.StreamLiveResponse {
				return &deskv1.StreamLiveResponse{Payload: &deskv1.StreamLiveResponse_TraceJson{TraceJson: b}}
			}); err != nil {
				return err
			}
		}
		if req.Msg.Audit != "" {
			if err := sendJSON("automation", h.s.automationView, func(b []byte) *deskv1.StreamLiveResponse {
				return &deskv1.StreamLiveResponse{Payload: &deskv1.StreamLiveResponse_AutomationJson{AutomationJson: b}}
			}); err != nil {
				return err
			}
		}
		return nil
	}

	for {
		select {
		case <-subCtx.Done():
			return nil
		case <-keepalive.C:
			if err := stream.Send(&deskv1.StreamLiveResponse{
				Payload: &deskv1.StreamLiveResponse_Keepalive{Keepalive: true},
			}); err != nil {
				return err
			}
		case err := <-done:
			if err != nil && subCtx.Err() == nil {
				return connectError(err)
			}
			return nil
		case ev := <-direct:
			b, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			var msg *deskv1.StreamLiveResponse
			if ev.Kind == rpc.EventKindSystem {
				msg = &deskv1.StreamLiveResponse{Payload: &deskv1.StreamLiveResponse_SchedulerEventJson{SchedulerEventJson: b}}
			} else {
				msg = &deskv1.StreamLiveResponse{Payload: &deskv1.StreamLiveResponse_DeskEventJson{DeskEventJson: b}}
			}
			if err := stream.Send(msg); err != nil {
				return err
			}
		case <-dirty:
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-subCtx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			if err := sendSnapshot(); err != nil {
				if subCtx.Err() != nil {
					return nil
				}
				return connectError(err)
			}
		}
	}
}

func (h *connectHandler) StreamEvents(ctx context.Context, req *connect.Request[deskv1.StreamEventsRequest], stream *connect.ServerStream[deskv1.StreamEventsResponse]) error {
	var mu sync.Mutex
	closed := false
	defer func() {
		mu.Lock()
		closed = true
		mu.Unlock()
	}()
	send := func(m *deskv1.StreamEventsResponse) error {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return nil
		}
		return stream.Send(m)
	}
	var sendErr error
	res, err := h.s.ctl.Events(ctx, rpc.EventsSubscribeParams{
		SinceSeq: req.Msg.SinceSeq,
		Kinds:    req.Msg.Kinds,
		Labels:   req.Msg.Labels,
	}, func(ev rpc.Event) {
		b, err := json.Marshal(ev)
		if err != nil {
			return
		}
		if err := send(&deskv1.StreamEventsResponse{
			Payload: &deskv1.StreamEventsResponse_EventJson{EventJson: b},
		}); err != nil && sendErr == nil {
			sendErr = err
		}
	})
	if sendErr != nil {
		return sendErr
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return connectError(err)
	}
	if res.Lagged {
		return send(&deskv1.StreamEventsResponse{
			Payload: &deskv1.StreamEventsResponse_Lagged{Lagged: true},
		})
	}
	return nil
}

func (h *connectHandler) ListAttention(ctx context.Context, _ *connect.Request[deskv1.ListAttentionRequest]) (*connect.Response[deskv1.ListAttentionResponse], error) {
	res, err := h.listAttentionProto(ctx)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(res), nil
}

func (h *connectHandler) listAttentionProto(ctx context.Context) (*deskv1.ListAttentionResponse, error) {
	res, err := rpc.Call[rpc.AttentionResult](ctx, h.s.ctl, rpc.MethodAttention, struct{}{})
	if err != nil {
		return nil, err
	}
	out := &deskv1.ListAttentionResponse{Items: make([]*deskv1.AttentionItem, 0, len(res.Items))}
	for _, it := range res.Items {
		var why []string
		if it.Repo != "" || it.Ref != "" {
			why = append(why, strings.TrimSpace(it.Repo+" "+it.Ref))
		}
		if it.Owner != "" {
			why = append(why, "owner "+it.Owner)
		}
		pb := &deskv1.AttentionItem{
			Kind:    it.Kind,
			Id:      it.ID,
			Title:   it.Title,
			Why:     strings.Join(why, ", "),
			Repo:    it.Repo,
			Owner:   it.Owner,
			Ref:     it.Ref,
			Url:     it.URL,
			Summary: it.Summary,
			Context: it.Context,
		}
		if !it.Since.IsZero() {
			pb.Since = timestamppb.New(it.Since)
		}
		for _, opt := range it.Options {
			pb.Options = append(pb.Options, &deskv1.QuestionOption{
				Id:          int32(opt.ID),
				Title:       opt.Title,
				Description: opt.Description,
				Recommended: opt.Recommended,
			})
		}
		out.Items = append(out.Items, pb)
	}
	return out, nil
}

func (h *connectHandler) OpenAttentionChat(ctx context.Context, req *connect.Request[deskv1.OpenAttentionChatRequest]) (*connect.Response[deskv1.OpenAttentionChatResponse], error) {
	m := req.Msg
	if m.Kind == "" || m.Id == "" || strings.ContainsAny(m.Kind+m.Id, " \n") {
		return nil, connectError(fmt.Errorf("%w: kind and id are required", errBadRequest))
	}
	res, err := rpc.Call[rpc.AttentionChatResult](ctx, h.s.ctl, rpc.MethodAttentionChat, rpc.AttentionChatParams{
		Kind: m.Kind, ID: m.Id, Title: m.Title, Why: m.Why,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.OpenAttentionChatResponse{
		Kind: res.Kind, Id: res.ID, Key: res.Key, Session: res.Session, Pool: res.Pool, Started: res.Started,
	}), nil
}

func (h *connectHandler) AnswerAttention(ctx context.Context, req *connect.Request[deskv1.AnswerAttentionRequest]) (*connect.Response[deskv1.AnswerAttentionResponse], error) {
	m := req.Msg
	res, err := rpc.Call[rpc.AttentionChatResult](ctx, h.s.ctl, rpc.MethodAttentionAnswer, rpc.AttentionAnswerParams{
		ExpectedTitle: m.ExpectedTitle, Kind: m.Kind, ID: m.Id, Option: int(m.Option), Note: m.Note,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.AnswerAttentionResponse{
		Kind: res.Kind, Id: res.ID, Key: res.Key, Session: res.Session, Pool: res.Pool, Started: res.Started,
	}), nil
}

func (h *connectHandler) GetOverview(ctx context.Context, _ *connect.Request[deskv1.GetOverviewRequest]) (*connect.Response[deskv1.GetOverviewResponse], error) {
	val, err := h.s.overview(syntheticRequest(ctx, ""))
	if err != nil {
		return nil, connectError(err)
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.GetOverviewResponse{OverviewJson: raw}), nil
}

func (h *connectHandler) GetTrace(ctx context.Context, req *connect.Request[deskv1.GetTraceRequest]) (*connect.Response[deskv1.GetTraceResponse], error) {
	r := syntheticRequest(ctx, req.Header().Get("Host"))
	r.SetPathValue("ref", req.Msg.Ref)
	q := r.URL.Query()
	if req.Msg.Inspect != "" {
		q.Set("inspect", req.Msg.Inspect)
	}
	if req.Msg.Timeline {
		q.Set("timeline", "1")
	}
	r.URL.RawQuery = q.Encode()
	val, err := h.s.traceView(r)
	if err != nil {
		return nil, connectError(err)
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.GetTraceResponse{TraceJson: raw}), nil
}

func (h *connectHandler) GetSystem(ctx context.Context, _ *connect.Request[deskv1.GetSystemRequest]) (*connect.Response[deskv1.GetSystemResponse], error) {
	val, err := h.s.systemView(syntheticRequest(ctx, ""))
	if err != nil {
		return nil, connectError(err)
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.GetSystemResponse{SystemJson: raw}), nil
}

func (h *connectHandler) GetImprovements(ctx context.Context, _ *connect.Request[deskv1.GetImprovementsRequest]) (*connect.Response[deskv1.GetImprovementsResponse], error) {
	val, err := h.s.improvements(syntheticRequest(ctx, ""))
	if err != nil {
		return nil, connectError(err)
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.GetImprovementsResponse{ImprovementsJson: raw}), nil
}

func (h *connectHandler) GetPushKey(_ context.Context, _ *connect.Request[deskv1.GetPushKeyRequest]) (*connect.Response[deskv1.GetPushKeyResponse], error) {
	if h.s.cfg.Push == nil {
		return connect.NewResponse(&deskv1.GetPushKeyResponse{}), nil
	}
	key := h.s.cfg.Push.publicKey()
	return connect.NewResponse(&deskv1.GetPushKeyResponse{Enabled: key != "", Key: key}), nil
}

func (h *connectHandler) SubscribePush(ctx context.Context, req *connect.Request[deskv1.SubscribePushRequest]) (*connect.Response[deskv1.SubscribePushResponse], error) {
	if h.s.cfg.Push == nil {
		return nil, connectError(fmt.Errorf("%w: push is not configured", domain.ErrNotFound))
	}
	if userFrom(ctx) != "" {
		w, err := rpc.Call[rpc.Whoami](ctx, h.s.ctl, rpc.MethodWhoami, struct{}{})
		if err != nil {
			return nil, connectError(err)
		}
		if len(w.Projects) > 0 {
			return nil, connectError(fmt.Errorf("%w: push notifications span every project; %s is limited to %s", errForbidden, w.Actor, strings.Join(w.Projects, ", ")))
		}
	}
	var keys webpush.Keys
	if req.Msg.Keys != nil {
		keys = webpush.Keys{P256dh: req.Msg.Keys.P256Dh, Auth: req.Msg.Keys.Auth}
	}
	if err := h.s.cfg.Push.subscribe(Subscription{Endpoint: req.Msg.Endpoint, Keys: keys}); err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.SubscribePushResponse{Ok: true}), nil
}

func (h *connectHandler) UnsubscribePush(_ context.Context, req *connect.Request[deskv1.UnsubscribePushRequest]) (*connect.Response[deskv1.UnsubscribePushResponse], error) {
	if h.s.cfg.Push == nil {
		return nil, connectError(fmt.Errorf("%w: push is not configured", domain.ErrNotFound))
	}
	if err := h.s.cfg.Push.unsubscribe(req.Msg.Endpoint); err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.UnsubscribePushResponse{Ok: true}), nil
}

func (h *connectHandler) ListAdminMethods(ctx context.Context, _ *connect.Request[deskv1.ListAdminMethodsRequest]) (*connect.Response[deskv1.ListAdminMethodsResponse], error) {
	val, err := h.s.rpcList(syntheticRequest(ctx, ""))
	if err != nil {
		return nil, connectError(err)
	}
	list := val.(RPCList)
	raw, err := json.Marshal(list)
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.ListAdminMethodsResponse{Methods: list.Methods, SchemasJson: raw}), nil
}

func (h *connectHandler) CallAdminMethod(ctx context.Context, req *connect.Request[deskv1.CallAdminMethodRequest]) (*connect.Response[deskv1.CallAdminMethodResponse], error) {
	m := req.Msg.Method
	dc, err := h.s.deskConfig(syntheticRequest(ctx, ""))
	if err != nil {
		return nil, connectError(err)
	}
	if !rpcAllowed(m, dc.RPC) {
		return nil, connectError(fmt.Errorf("%w: method %q is not allowed from Desk", errForbidden, m))
	}
	if len(req.Msg.ParamsJson) > maxRPCBody {
		return nil, connectError(fmt.Errorf("%w: request body exceeds %d bytes", errBadRequest, maxRPCBody))
	}
	params := json.RawMessage(bytes.TrimSpace(req.Msg.ParamsJson))
	if len(params) == 0 {
		params = json.RawMessage("{}")
	} else if !json.Valid(params) {
		return nil, connectError(fmt.Errorf("%w: invalid JSON params", errBadRequest))
	}
	var out json.RawMessage
	if err := h.s.ctl.Call(ctx, m, params, &out); err != nil {
		return nil, connectError(err)
	}
	if len(out) == 0 {
		out = json.RawMessage("{}")
	}
	return connect.NewResponse(&deskv1.CallAdminMethodResponse{ResultJson: out}), nil
}

func toProtoEmbeds(list []EmbedView) *deskv1.ListEmbedsResponse {
	out := &deskv1.ListEmbedsResponse{Embeds: make([]*deskv1.Embed, 0, len(list))}
	for _, e := range list {
		out.Embeds = append(out.Embeds, &deskv1.Embed{
			Id: e.ID, Label: e.Label, Url: e.URL, Sandbox: e.Sandbox, Allow: e.Allow,
		})
	}
	return out
}

func toProtoChatSession(cs ChatSession) *deskv1.ChatSession {
	pb := &deskv1.ChatSession{
		Id:            cs.ID,
		Key:           cs.Key,
		Pool:          cs.Pool,
		Title:         cs.Title,
		Alive:         cs.Alive,
		State:         cs.State,
		Named:         cs.Named,
		Room:          cs.Room,
		ReplyMode:     cs.ReplyMode,
		Prompt:        cs.Prompt,
		ParentSession: cs.ParentSession,
		RootSeq:       cs.RootSeq,
		RootMessage:   cs.RootMessage,
		ThreadCount:   int32(cs.ThreadCount),
	}
	if !cs.Updated.IsZero() {
		pb.UpdatedAt = timestamppb.New(cs.Updated)
	}
	for _, b := range cs.Bindings {
		pb.Bindings = append(pb.Bindings, toProtoRoomBinding(b))
	}
	return pb
}

func sessionInfoToProtoChat(si rpc.SessionInfo) *deskv1.ChatSession {
	cs := ChatSession{
		ID:    si.ID,
		Title: si.DisplayName,
		Alive: si.Alive,
		State: "idle",
	}
	if si.Ticket != nil {
		f, _ := domain.DecodeFields[domain.SessionFields](*si.Ticket)
		cs.Key = f.Key
		cs.Pool = si.Ticket.Pool
		if cs.Title == "" {
			cs.Title = f.DisplayName
		}
		if cs.Title == "" {
			cs.Title = si.Ticket.Title
		}
		cs.Named = f.Named
		cs.Room = f.Room
		cs.ReplyMode = f.ReplyMode
		cs.Prompt = f.Prompt
		cs.ParentSession = f.ParentSession
		cs.RootSeq = f.RootSeq
		cs.RootMessage = f.RootMessage
		cs.Updated = si.Ticket.UpdatedAt
		if f.Suspended {
			cs.State = "suspended"
		}
		if si.Busy {
			cs.State = "working"
		}
		if si.Ticket.Status == domain.StatusClosed {
			cs.State = "archived"
		}
	}
	return toProtoChatSession(cs)
}

func fromProtoAttachments(atts []*deskv1.Attachment) []rpc.AttachmentContent {
	if len(atts) == 0 {
		return nil
	}
	out := make([]rpc.AttachmentContent, 0, len(atts))
	for _, a := range atts {
		if a == nil {
			continue
		}
		out = append(out, rpc.AttachmentContent{Name: a.Name, MimeType: a.MimeType, Data: a.Data})
	}
	return out
}

func toProtoSessionEvent(ev rpc.SessionEvent) *deskv1.SessionEvent {
	pb := &deskv1.SessionEvent{
		Session:    ev.Session,
		Seq:        ev.Seq,
		First:      ev.First,
		Type:       ev.Type,
		Text:       ev.Text,
		Context:    ev.Context,
		RawPrompt:  ev.RawPrompt,
		StopReason: ev.StopReason,
		Error:      ev.Error,
		Status:     string(ev.Status),
		Resolution: ev.Resolution,
	}
	if ev.Time != nil && !ev.Time.IsZero() {
		pb.Time = timestamppb.New(*ev.Time)
	}
	for _, img := range ev.Images {
		pb.Images = append(pb.Images, &deskv1.SessionImage{MimeType: img.MimeType, Data: img.Data})
	}
	for _, m := range ev.Messages {
		pb.Messages = append(pb.Messages, &deskv1.PromptMessage{
			Id:      m.ID,
			From:    m.From,
			Text:    m.Text,
			Origin:  toProtoOrigin(m.Origin),
			Passive: m.Passive,
		})
	}
	if ev.Tool != nil {
		pb.Tool = &deskv1.ToolSummary{
			Id:     ev.Tool.ID,
			Title:  ev.Tool.Title,
			Status: ev.Tool.Status,
			Input:  ev.Tool.Input,
			Output: ev.Tool.Output,
			Target: ev.Tool.Target,
			Intent: ev.Tool.Intent,
		}
	}
	if ev.Usage != nil {
		pb.Usage = &deskv1.Usage{Used: int32(ev.Usage.Used), Size: int32(ev.Usage.Size)}
	}
	return pb
}
