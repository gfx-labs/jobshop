package postgres

import (
	"context"
	"database/sql"
	"strings"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
)

// Postgres collection dialect (#579): partitioned records table, jsonb
// values, expression indexes, and GIN tsvector search. Binding the
// collection name in WHERE clauses lets the planner prune to its
// partition at execution.

// field is the text expression of a JSON path in value.
func field(path string) string {
	return "(value #>> '{" + strings.ReplaceAll(path, ".", ",") + "}')"
}

// fieldIndex names the parent index of a JSON path. Indexes on the
// partitioned parent apply to every partition, and collections that
// declare the same path share one.
func fieldIndex(path string) string { return "rf_" + strings.ReplaceAll(path, ".", "__") }

// searchText joins the search fields into one text, for the GIN index
// and the query alike.
func searchText(spec store.CollectionSpec) string {
	parts := make([]string, len(spec.Search))
	for i, f := range spec.Search {
		parts[i] = "coalesce(" + field(f.Path) + ", '')"
	}
	return strings.Join(parts, " || ' ' || ")
}

func tsv(spec store.CollectionSpec) string {
	return "to_tsvector('english', " + searchText(spec) + ")"
}

// registerDDL creates spec's partition, field indexes, unique indexes
// and search index if missing.
func registerDDL(spec store.CollectionSpec) []string {
	part := "records_" + spec.Name
	out := []string{"CREATE TABLE IF NOT EXISTS " + part + " PARTITION OF records FOR VALUES IN (" + ticketstore.QuoteLit(spec.Name) + ")"}
	for _, f := range spec.Index {
		out = append(out, "CREATE INDEX IF NOT EXISTS "+fieldIndex(f.Path)+" ON records ("+field(f.Path)+", created_at)")
	}
	// A unique index on a partitioned parent must include the partition
	// key, so each one lives on its collection's partition.
	for _, f := range spec.Unique {
		out = append(out, "CREATE UNIQUE INDEX IF NOT EXISTS ru_"+spec.Name+"_"+f.Name+" ON "+part+" ("+
			field(f.Path)+") WHERE "+field(f.Path)+" != ''")
	}
	if len(spec.Search) > 0 {
		out = append(out, "CREATE INDEX IF NOT EXISTS rs_"+spec.Name+" ON "+part+" USING gin ("+tsv(spec)+")")
	}
	return out
}

func registerCollection(ctx context.Context, tx *sql.Tx, spec store.CollectionSpec) error {
	for _, ddl := range registerDDL(spec) {
		if _, err := tx.ExecContext(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) collectionDialect() ticketstore.CollectionDialect {
	d := ticketstore.CollectionDialect{
		FieldExpr: field,
		CollectionCond: func(p, name string) *bqb.Query {
			return bqb.New(p+"collection = ?", name)
		},
		ValueRead: func(p string) string { return "CAST(" + p + "value AS TEXT)" },
		ValueBind: "CAST(? AS jsonb)",
		Register:  registerCollection,
	}
	d.Search = func(ctx context.Context, spec store.CollectionSpec, words []string, limit int, readMany func(context.Context, *bqb.Query) ([]store.Record, error)) ([]store.Record, error) {
		v := tsv(spec)
		cols := d.Columns("")
		// As the recall query: ts_rank divided by the log of the word count,
		// so a short focused match beats a long one, as bm25 does.
		nwords := "cardinality(regexp_split_to_array(trim(" + searchText(spec) + "), '\\s+'))"
		out := []store.Record{}
		for _, m := range recallMatch(words) {
			q := bqb.New("SELECT "+cols+" FROM records, to_tsquery('english', ?) q WHERE collection = ? AND "+v+
				" @@ q ORDER BY ts_rank("+v+", q) / ln(2 + "+nwords+") DESC, created_at, key LIMIT ?", m, spec.Name, limit)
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
