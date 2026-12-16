package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
)

// SQLite collection dialect (#579): partial indexes on records, FTS5
// tables with keymap for O(1) delete-by-rowid (#1338), SQLITE_SCHEMA
// read retries (#1069), and writer log tags. The collection name is
// written as a literal in WHERE clauses so SQLite can match partial
// indexes.

// field is the text expression of a JSON path in value. Index and query
// use the same text, so the index applies.
func field(path string) string {
	return "CAST(json_extract(value, '$." + path + "') AS TEXT)"
}

// registerDDL creates spec's field indexes, unique indexes and FTS5
// table if missing.
func registerDDL(spec store.CollectionSpec) []string {
	var out []string
	name := ticketstore.QuoteLit(spec.Name)
	for _, f := range spec.Index {
		out = append(out, "CREATE INDEX IF NOT EXISTS ri_"+spec.Name+"_"+f.Name+" ON records ("+
			field(f.Path)+", created_at, key) WHERE collection = "+name)
	}
	for _, f := range spec.Unique {
		out = append(out, "CREATE UNIQUE INDEX IF NOT EXISTS ru_"+spec.Name+"_"+f.Name+" ON records ("+
			field(f.Path)+") WHERE collection = "+name+" AND "+field(f.Path)+" != ''")
	}
	if len(spec.Search) > 0 {
		out = append(out, "CREATE VIRTUAL TABLE IF NOT EXISTS fts_"+spec.Name+" USING fts5(key UNINDEXED, body)")
	}
	return out
}

// keymap names the table that maps a collection's keys to the rowids of
// their FTS documents. The FTS table has key UNINDEXED, so deleting a
// document by key reads every document of the table, while the writer is
// held (#1338: ~0.3s per journals write on gasserver's database).
func keymap(name string) string { return "fts_" + name + "_keymap" }

// ensureKeymap creates the key map and, when it did not exist, fills it
// from the documents the FTS table already has.
func ensureKeymap(ctx context.Context, tx *sql.Tx, name string) error {
	var have int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?", keymap(name)).Scan(&have); err != nil {
		return err
	}
	if have > 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, "CREATE TABLE "+keymap(name)+" (key TEXT PRIMARY KEY, id INTEGER NOT NULL) WITHOUT ROWID"); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO "+keymap(name)+" (key, id) SELECT key, rowid FROM fts_"+name+" ORDER BY rowid")
	return err
}

func registerCollection(ctx context.Context, tx *sql.Tx, spec store.CollectionSpec) error {
	for _, ddl := range registerDDL(spec) {
		if _, err := tx.ExecContext(ctx, ddl); err != nil {
			return err
		}
	}
	if len(spec.Search) > 0 {
		return ensureKeymap(ctx, tx, spec.Name)
	}
	return nil
}

// reindex refreshes key's FTS document.
func reindex(ctx context.Context, tx *sql.Tx, spec store.CollectionSpec, key string) error {
	if len(spec.Search) == 0 {
		return nil
	}
	parts := make([]string, len(spec.Search))
	for i, f := range spec.Search {
		parts[i] = "coalesce(" + field(f.Path) + ", '')"
	}
	t, km := "fts_"+spec.Name, keymap(spec.Name)
	var old int64
	err := tx.QueryRowContext(ctx, "SELECT id FROM "+km+" WHERE key = ?", key).Scan(&old)
	switch {
	case err == nil:
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+t+" WHERE rowid = ?", old); err != nil {
			return err
		}
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}
	text, args, err := bqb.New("INSERT INTO "+t+" (key, body) SELECT key, "+strings.Join(parts, " || char(10) || ")+
		" FROM records WHERE collection = "+ticketstore.QuoteLit(spec.Name)+" AND key = ?", key).ToSql()
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, text, args...)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		_, derr := tx.ExecContext(ctx, "DELETE FROM "+km+" WHERE key = ?", key)
		return errors.Join(err, derr)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT OR REPLACE INTO "+km+" (key, id) VALUES (?, ?)", key, id)
	return err
}

func beforeCollectionDelete(ctx context.Context, tx *sql.Tx, spec store.CollectionSpec, where *bqb.Query) error {
	if len(spec.Search) == 0 {
		return nil
	}
	// By rowid: a delete by key scans the whole FTS table (#1338).
	q1, args1, err := bqb.New("DELETE FROM fts_"+spec.Name+" WHERE rowid IN (SELECT id FROM "+keymap(spec.Name)+
		" WHERE key IN (SELECT key FROM records WHERE ?))", where).ToSql()
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, q1, args1...); err != nil {
		return err
	}
	q2, args2, err := bqb.New("DELETE FROM "+keymap(spec.Name)+" WHERE key IN (SELECT key FROM records WHERE ?)", where).ToSql()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, q2, args2...)
	return err
}

func (s *Store) collectionDialect() ticketstore.CollectionDialect {
	d := ticketstore.CollectionDialect{
		FieldExpr: field,
		CollectionCond: func(p, name string) *bqb.Query {
			return bqb.New(p + "collection = " + ticketstore.QuoteLit(name))
		},
		ValueRead:    func(p string) string { return p + "value" },
		ValueBind:    "?",
		Register:     registerCollection,
		AfterWrite:   reindex,
		BeforeDelete: beforeCollectionDelete,
		Write: func(ctx context.Context, name, key string, fn func(*sql.Tx) error) error {
			return s.WriteTx(withWriteTag(ctx, name, key), fn)
		},
		Read: func(ctx context.Context, fn func(ticketstore.DBTX) error) error {
			var err error
			for try := range schemaTries {
				if err = fn(s.rdb); !isSchema(err) {
					break
				}
				if try < schemaTries-1 && !ticketstore.BusyWait(ctx, try) {
					break
				}
			}
			return err
		},
	}
	d.Search = func(ctx context.Context, spec store.CollectionSpec, words []string, limit int, readMany func(context.Context, *bqb.Query) ([]store.Record, error)) ([]store.Record, error) {
		t := "fts_" + spec.Name
		cols := d.Columns("r.")
		lit := ticketstore.QuoteLit(spec.Name)
		out := []store.Record{}
		for _, m := range recallMatch(words) {
			q := bqb.New("SELECT "+cols+" FROM "+t+" JOIN records r ON r.collection = "+lit+
				" AND r.key = "+t+".key WHERE "+t+" MATCH ? ORDER BY bm25("+t+"), r.created_at, r.key LIMIT ?", m, limit)
			var err error
			if out, err = readMany(ctx, q); err != nil {
				return nil, err
			}
			if len(out) > 0 {
				break
			}
		}
		return out, nil
	}
	return d
}
