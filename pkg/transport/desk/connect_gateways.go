package desk

import (
	"context"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gfx-labs/jobshop/pkg/domain"
	deskv1 "github.com/gfx-labs/jobshop/pkg/transport/desk/gen/jobshop/desk/v1"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (h *connectHandler) ListRoomBindings(ctx context.Context, req *connect.Request[deskv1.ListRoomBindingsRequest]) (*connect.Response[deskv1.ListRoomBindingsResponse], error) {
	list, err := rpc.Call[[]domain.RoomBinding](ctx, h.s.ctl, rpc.MethodRoomBindingList, rpc.RoomBindingListParams{
		Session: req.Msg.Session,
		Gateway: req.Msg.Gateway,
		Channel: req.Msg.Channel,
	})
	if err != nil {
		return nil, connectError(err)
	}
	out := &deskv1.ListRoomBindingsResponse{Bindings: make([]*deskv1.RoomBinding, 0, len(list))}
	for _, b := range list {
		out.Bindings = append(out.Bindings, toProtoRoomBinding(b))
	}
	return connect.NewResponse(out), nil
}

func (h *connectHandler) BindRoom(ctx context.Context, req *connect.Request[deskv1.BindRoomRequest]) (*connect.Response[deskv1.BindRoomResponse], error) {
	m := req.Msg
	b, err := rpc.Call[domain.RoomBinding](ctx, h.s.ctl, rpc.MethodRoomBindingPut, rpc.RoomBindingPutParams{
		Session:     m.Session,
		Gateway:     m.Gateway,
		Channel:     m.Channel,
		Label:       m.Label,
		Direction:   m.Direction,
		RelayHumans: m.RelayHumans,
		Meta:        m.Meta,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.BindRoomResponse{Binding: toProtoRoomBinding(b)}), nil
}

func (h *connectHandler) UnbindRoom(ctx context.Context, req *connect.Request[deskv1.UnbindRoomRequest]) (*connect.Response[deskv1.UnbindRoomResponse], error) {
	m := req.Msg
	res, err := rpc.Call[rpc.DeleteResult](ctx, h.s.ctl, rpc.MethodRoomBindingDelete, rpc.RoomBindingDeleteParams{
		Gateway: m.Gateway,
		Channel: m.Channel,
		Session: m.Session,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.UnbindRoomResponse{Removed: res.Removed}), nil
}

func (h *connectHandler) ListGateways(ctx context.Context, req *connect.Request[deskv1.ListGatewaysRequest]) (*connect.Response[deskv1.ListGatewaysResponse], error) {
	list, err := rpc.Call[[]domain.GatewayRecord](ctx, h.s.ctl, rpc.MethodGatewayList, rpc.GatewayListParams{
		Kind: req.Msg.Kind,
	})
	if err != nil {
		return nil, connectError(err)
	}
	out := &deskv1.ListGatewaysResponse{Gateways: make([]*deskv1.GatewayRecord, 0, len(list))}
	for _, g := range list {
		out.Gateways = append(out.Gateways, toProtoGatewayRecord(g))
	}
	return connect.NewResponse(out), nil
}

func (h *connectHandler) UpsertGateway(ctx context.Context, req *connect.Request[deskv1.UpsertGatewayRequest]) (*connect.Response[deskv1.UpsertGatewayResponse], error) {
	m := req.Msg
	g, err := rpc.Call[domain.GatewayRecord](ctx, h.s.ctl, rpc.MethodGatewayPut, rpc.GatewayPutParams{
		Name:    m.Name,
		Kind:    m.Kind,
		Label:   m.Label,
		Enabled: m.Enabled,
		Config:  m.ConfigJson,
		Status:  m.Status,
		Error:   m.Error,
		Seen:    m.Seen,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.UpsertGatewayResponse{Gateway: toProtoGatewayRecord(g)}), nil
}

func (h *connectHandler) DeleteGateway(ctx context.Context, req *connect.Request[deskv1.DeleteGatewayRequest]) (*connect.Response[deskv1.DeleteGatewayResponse], error) {
	res, err := rpc.Call[rpc.DeleteResult](ctx, h.s.ctl, rpc.MethodGatewayDelete, rpc.GatewayDeleteParams{
		Name: req.Msg.Name,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.DeleteGatewayResponse{Removed: res.Removed}), nil
}

func (h *connectHandler) GetGatewayState(ctx context.Context, req *connect.Request[deskv1.GetGatewayStateRequest]) (*connect.Response[deskv1.GetGatewayStateResponse], error) {
	st, err := rpc.Call[domain.GatewayState](ctx, h.s.ctl, rpc.MethodGatewayStateGet, rpc.GatewayStateGetParams{
		Gateway: req.Msg.Gateway,
		Scope:   req.Msg.Scope,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.GetGatewayStateResponse{State: toProtoGatewayState(st)}), nil
}

func (h *connectHandler) SetGatewayState(ctx context.Context, req *connect.Request[deskv1.SetGatewayStateRequest]) (*connect.Response[deskv1.SetGatewayStateResponse], error) {
	m := req.Msg
	st, err := rpc.Call[domain.GatewayState](ctx, h.s.ctl, rpc.MethodGatewayStateSet, rpc.GatewayStateSetParams{
		Gateway:    m.Gateway,
		Scope:      m.Scope,
		Session:    m.Session,
		Channel:    m.Channel,
		LastSeq:    m.LastSeq,
		Cursor:     m.Cursor,
		Data:       m.DataJson,
		IfRevision: m.IfRevision,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.SetGatewayStateResponse{State: toProtoGatewayState(st)}), nil
}

func (h *connectHandler) ListGatewayStates(ctx context.Context, req *connect.Request[deskv1.ListGatewayStatesRequest]) (*connect.Response[deskv1.ListGatewayStatesResponse], error) {
	m := req.Msg
	list, err := rpc.Call[[]domain.GatewayState](ctx, h.s.ctl, rpc.MethodGatewayStateList, rpc.GatewayStateListParams{
		Gateway: m.Gateway,
		Session: m.Session,
		Channel: m.Channel,
	})
	if err != nil {
		return nil, connectError(err)
	}
	out := &deskv1.ListGatewayStatesResponse{States: make([]*deskv1.GatewayState, 0, len(list))}
	for _, st := range list {
		out.States = append(out.States, toProtoGatewayState(st))
	}
	return connect.NewResponse(out), nil
}

func (h *connectHandler) DeleteGatewayState(ctx context.Context, req *connect.Request[deskv1.DeleteGatewayStateRequest]) (*connect.Response[deskv1.DeleteGatewayStateResponse], error) {
	res, err := rpc.Call[rpc.DeleteResult](ctx, h.s.ctl, rpc.MethodGatewayStateDelete, rpc.GatewayStateGetParams{
		Gateway: req.Msg.Gateway,
		Scope:   req.Msg.Scope,
	})
	if err != nil {
		return nil, connectError(err)
	}
	return connect.NewResponse(&deskv1.DeleteGatewayStateResponse{Removed: res.Removed}), nil
}

func fromProtoOrigin(o *deskv1.MessageOrigin) *domain.MessageOrigin {
	if o == nil {
		return nil
	}
	return &domain.MessageOrigin{
		Gateway:   o.Gateway,
		Channel:   o.Channel,
		MessageID: o.MessageId,
		Author:    o.Author,
		AuthorID:  o.AuthorId,
	}
}

func toProtoOrigin(o *domain.MessageOrigin) *deskv1.MessageOrigin {
	if o == nil {
		return nil
	}
	return &deskv1.MessageOrigin{
		Gateway:   o.Gateway,
		Channel:   o.Channel,
		MessageId: o.MessageID,
		Author:    o.Author,
		AuthorId:  o.AuthorID,
	}
}

func fromProtoBindingInput(session string, in *deskv1.RoomBindingInput) *rpc.RoomBindingPutParams {
	if in == nil {
		return nil
	}
	return &rpc.RoomBindingPutParams{
		Session:     session,
		Gateway:     in.Gateway,
		Channel:     in.Channel,
		Label:       in.Label,
		Direction:   in.Direction,
		RelayHumans: in.RelayHumans,
		Meta:        in.Meta,
	}
}

func fromProtoBindingInputs(session string, list []*deskv1.RoomBindingInput) []rpc.RoomBindingPutParams {
	if len(list) == 0 {
		return nil
	}
	out := make([]rpc.RoomBindingPutParams, 0, len(list))
	for _, in := range list {
		if b := fromProtoBindingInput(session, in); b != nil {
			out = append(out, *b)
		}
	}
	return out
}

func toProtoRoomBinding(b domain.RoomBinding) *deskv1.RoomBinding {
	pb := &deskv1.RoomBinding{
		Gateway:     b.Gateway,
		Channel:     b.Channel,
		Session:     b.Session,
		Label:       b.Label,
		Direction:   b.EffectiveDirection(),
		RelayHumans: b.RelaysHumans(),
		Source:      b.Source,
		Meta:        b.Meta,
		CreatedBy:   b.CreatedBy,
	}
	if !b.CreatedAt.IsZero() {
		pb.CreatedAt = timestamppb.New(b.CreatedAt)
	}
	if !b.UpdatedAt.IsZero() {
		pb.UpdatedAt = timestamppb.New(b.UpdatedAt)
	}
	return pb
}

func toProtoGatewayRecord(g domain.GatewayRecord) *deskv1.GatewayRecord {
	pb := &deskv1.GatewayRecord{
		Name:       g.Name,
		Kind:       g.Kind,
		Label:      g.Label,
		Enabled:    g.Enabled,
		ConfigJson: g.Config,
		Status:     g.Status,
		Error:      g.Error,
		Source:     g.Source,
		UpdatedBy:  g.UpdatedBy,
	}
	if !g.LastSeenAt.IsZero() {
		pb.LastSeenAt = timestamppb.New(g.LastSeenAt)
	}
	if !g.UpdatedAt.IsZero() {
		pb.UpdatedAt = timestamppb.New(g.UpdatedAt)
	}
	return pb
}

func toProtoGatewayState(s domain.GatewayState) *deskv1.GatewayState {
	pb := &deskv1.GatewayState{
		Gateway:  s.Gateway,
		Scope:    s.Scope,
		Session:  s.Session,
		Channel:  s.Channel,
		LastSeq:  s.LastSeq,
		Cursor:   s.Cursor,
		DataJson: s.Data,
		Revision: s.Revision,
	}
	if !s.UpdatedAt.IsZero() {
		pb.UpdatedAt = timestamppb.New(s.UpdatedAt)
	}
	return pb
}
