package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"golang.org/x/sys/unix"

	"github.com/gfx-labs/jobshop/pkg/config"
	idgen "github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/postgres"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// lockFile acquires exclusive ownership of a controller root.
func lockFile(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fmt.Errorf("another controller holds %s", path)
		}
		return nil, err
	}
	// Unlock before close (#601): a flock belongs to the open file
	// description, and a child forked by another goroutine holds a copy
	// until its exec closes it, so close alone can leave the lock held and
	// a restarted controller in the same process fails to take it.
	return func() {
		_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		_ = f.Close()
	}, nil
}

// listenSocket binds a unix socket, replacing a stale one. The controller lock
// guarantees no live owner exists for any socket under the root.
func listenSocket(path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

// storeOptions are the options both stores take.
type storeOptions struct {
	Now      func() time.Time
	Prefix   func(string) string
	IDs      func(string) idgen.Spec
	OnCommit func()
	Log      *slog.Logger
}

// openStore opens the configured ticket store (#493): SQLite at
// root.DB() unless store.driver is postgres.
func openStore(ctx context.Context, root config.Root, sc config.Store, opt storeOptions) (store.Store, error) {
	if sc.DriverName() != config.StorePostgres {
		return sqlite.Open(ctx, root.DB(), sqlite.Options{Now: opt.Now, Prefix: opt.Prefix, IDs: opt.IDs, OnCommit: opt.OnCommit, Log: opt.Log})
	}
	dsn, err := sc.DSN(ctx, root.Dir)
	if err != nil {
		return nil, err
	}
	return postgres.Open(ctx, dsn, postgres.Options{Now: opt.Now, Prefix: opt.Prefix, IDs: opt.IDs, OnCommit: opt.OnCommit})
}

// startSocket joins the listener and its clients to the controller's group.
// Calling the returned cancel function stops just this socket.
func startSocket(parent context.Context, group *sync.WaitGroup, log *slog.Logger, ln net.Listener, connect func(context.Context, net.Conn, *rpc.Gate) *acp.Connection) context.CancelFunc {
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
