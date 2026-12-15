package sqlite

import (
	"context"
	"database/sql"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Collection registers spec and returns its handle (#579). Registration
// is idempotent.
func (s *Store) Collection(ctx context.Context, spec store.CollectionSpec) (store.Collection, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	return s.reg.open(ctx, s, spec)
}

// DB is the store's write database. storemigrate copies into it.
func (s *Store) DB() *sql.DB { return s.db }

// WriteTx runs fn in a write transaction, as the ticket writes do.
func (s *Store) WriteTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return s.sqlTx(ctx, fn)
}

// readDB is the pool for collection reads outside a transaction: the
// query-only readers when the store has them, else the writer. A read
// inside a write transaction uses the transaction.
func (s *Store) readDB() *sql.DB { return s.rdb }
