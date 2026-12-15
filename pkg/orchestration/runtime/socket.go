package runtime

import (
	"context"
	"log/slog"
	"net"
	"sync"

	acp "github.com/coder/acp-go-sdk"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// StartSocket joins the listener and its clients to the controller's group.
// Calling the returned cancel function stops just this socket.
func StartSocket(parent context.Context, group *sync.WaitGroup, log *slog.Logger, ln net.Listener, connect func(context.Context, net.Conn, *rpc.Gate) *acp.Connection) context.CancelFunc {
	ctx, cancel := context.WithCancel(parent)
	group.Go(func() {
		<-ctx.Done()
		_ = ln.Close()
	})
	group.Go(func() {
		var conns sync.WaitGroup
		defer conns.Wait()
		for {
			nc, err := ln.Accept()
			if err != nil {
				if ctx.Err() == nil {
					log.ErrorContext(ctx, "accept", "addr", ln.Addr(), "err", err)
					cancel()
				}
				return
			}
			conns.Go(func() {
				// Subscribe handlers need their peer set before the first request.
				gate := rpc.NewGate(nc)
				conn := connect(ctx, nc, gate)
				conn.SetLogger(rpc.QuietLogger(log))
				gate.Open()
				select {
				case <-conn.Done(): // client hung up
				case <-ctx.Done(): // socket or controller stopping
				}
				_ = nc.Close()
			})
		}
	})
	return cancel
}
