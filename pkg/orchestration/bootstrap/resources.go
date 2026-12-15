// Package bootstrap opens controller resources under the root lock.
package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gfx-labs/jobshop/pkg/config"
	idgen "github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/postgres"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// Lock acquires exclusive ownership of a controller root.
func Lock(path string) (func(), error) {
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

// Listen binds a unix socket, replacing a stale one. The controller lock
// guarantees no live owner exists for any socket under the root.
func Listen(path string) (net.Listener, error) {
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

// StoreOptions are the options both stores take.
type StoreOptions struct {
	Now      func() time.Time
	Prefix   func(string) string
	IDs      func(string) idgen.Spec
	OnCommit func()
}

// OpenStore opens the configured ticket store (#493): SQLite at
// root.DB() unless store.driver is postgres.
func OpenStore(ctx context.Context, root config.Root, sc config.Store, opt StoreOptions) (store.Store, error) {
	if sc.DriverName() != config.StorePostgres {
		return sqlite.Open(ctx, root.DB(), sqlite.Options{Now: opt.Now, Prefix: opt.Prefix, IDs: opt.IDs, OnCommit: opt.OnCommit})
	}
	dsn, err := sc.DSN(ctx, root.Dir)
	if err != nil {
		return nil, err
	}
	return postgres.Open(ctx, dsn, postgres.Options{Now: opt.Now, Prefix: opt.Prefix, IDs: opt.IDs, OnCommit: opt.OnCommit})
}
