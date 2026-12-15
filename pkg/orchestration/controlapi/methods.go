package controlapi

import (
	"context"
	"encoding/json"
	"time"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Register binds the wire decoders for the API. The controller binds
// events.subscribe separately because it needs the caller's connection.
func Register[C, S any](methods map[string]rpc.Method[C, S], request func(C, S) (*Service, rpc.Whoami)) {
	api := map[string]rpc.Method[*Service, rpc.Whoami]{
		rpc.MethodWhoami:         rpc.Bind((*Service).whoami),
		rpc.MethodVersion:        rpc.Bind((*Service).version),
		rpc.MethodTicketCreate:   rpc.Bind((*Service).create),
		rpc.MethodTicketShow:     rpc.Bind((*Service).show),
		rpc.MethodTicketTrace:    rpc.Bind((*Service).trace),
		rpc.MethodTicketGraph:    rpc.Bind((*Service).TicketGraph),
		rpc.MethodTicketTimeline: rpc.Bind((*Service).TicketTimeline),
		rpc.MethodTicketList:     rpc.Bind((*Service).List),
		rpc.MethodTicketUpdate:   rpc.Bind((*Service).update),
		rpc.MethodTicketClose:    rpc.Bind((*Service).CloseTicket),
		rpc.MethodTicketReopen:   rpc.Bind((*Service).reopen),
		rpc.MethodReady:          rpc.Bind((*Service).ready),
		rpc.MethodCommentAdd:     rpc.Bind((*Service).Comment),
		rpc.MethodEdgeAdd:        rpc.Bind((*Service).edgeAdd),
		rpc.MethodEdgeRemove:     rpc.Bind((*Service).edgeRemove),
		rpc.MethodLabelAdd:       rpc.Bind((*Service).labelAdd),
		rpc.MethodLabelRemove:    rpc.Bind((*Service).labelRemove),
		rpc.MethodClaim:          rpc.Bind((*Service).Claim),
		rpc.MethodHeartbeat:      rpc.Bind((*Service).heartbeat),
		rpc.MethodRelease:        rpc.Bind((*Service).Release),
		rpc.MethodHandoff:        rpc.Bind((*Service).handoff),
		rpc.MethodSessionNew:     rpc.Bind((*Service).sessionNew),
		rpc.MethodSessionList:    rpc.Bind((*Service).SessionList),
		rpc.MethodSessionReap:    rpc.Bind((*Service).sessionReap),
		rpc.MethodSessionRestart: rpc.Bind((*Service).sessionRestart),
		rpc.MethodSessionCancel:  rpc.Bind((*Service).sessionCancel),
		rpc.MethodShutdown:       rpc.Bind((*Service).shutdown),
		rpc.MethodDeskConfig:     rpc.Bind((*Service).deskConfig),
		rpc.MethodStatusSummary:  rpc.Bind((*Service).StatusSummary),
		rpc.MethodSystemStatus:   rpc.Bind((*Service).systemStatus),
	}
	for name, method := range api {
		if _, ok := methods[name]; ok {
			panic("duplicate RPC method: " + name)
		}
		methods[name] = rpc.Method[C, S]{
			Params: method.Params,
			Call: func(c C, ctx context.Context, sc S, raw json.RawMessage) (any, error) {
				service, who := request(c, sc)
				return method.Call(service, ctx, who, raw)
			},
		}
	}
}

func (c *Service) whoami(_ context.Context, sc rpc.Whoami, _ struct{}) (any, error) {
	return sc, nil
}

// version is open to every caller: post-merge sessions check the deploy
// with it.
func (c *Service) version(_ context.Context, _ rpc.Whoami, _ struct{}) (any, error) {
	return c.Build, nil
}

func (c *Service) deskConfig(_ context.Context, sc rpc.Whoami, _ struct{}) (any, error) {
	if err := RequireAdmin(sc, "desk config"); err != nil {
		return nil, err
	}
	return c.Config().Desk, nil
}

func (c *Service) shutdown(_ context.Context, sc rpc.Whoami, p rpc.ShutdownParams) (any, error) {
	if err := RequireAdmin(sc, "shutdown"); err != nil {
		return nil, err
	}
	if p.All {
		// Ending sessions takes a while; the caller waits for the socket to
		// close rather than for this response.
		go c.StopAll()
		return struct{}{}, nil
	}
	// Let the response flush before sockets close.
	time.AfterFunc(50*time.Millisecond, c.Cancel)
	return struct{}{}, nil
}
