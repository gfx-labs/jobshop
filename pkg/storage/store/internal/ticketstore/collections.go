package ticketstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Collections (#579): shared engine over records, parameterized by
// CollectionDialect for SQLite (partial indexes, FTS5 + keymap,
// SQLITE_SCHEMA retry, writer tags) and Postgres (partitioning, jsonb,
// GIN tsvector).

// claimTries bounds how often Claim moves to the next row after losing
// a race for one, as InboxClaim.
const claimTries = 10

// defaultSearchLimit is Search's limit when none is given, as recall's.
const defaultSearchLimit = 10

// QuoteLit quotes a validated name as an SQL string literal.
func QuoteLit(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// CollectionDialect supplies engine-specific SQL and hooks for collections.
type CollectionDialect struct {
	FieldExpr      func(path string) string
	CollectionCond func(prefix, name string) *bqb.Query
	ValueRead      func(prefix string) string
	ValueBind      string
	Register       func(ctx context.Context, tx *sql.Tx, spec store.CollectionSpec) error
	AfterWrite     func(ctx context.Context, tx *sql.Tx, spec store.CollectionSpec, key string) error
	BeforeDelete   func(ctx context.Context, tx *sql.Tx, spec store.CollectionSpec, where *bqb.Query) error
	Search         func(ctx context.Context, spec store.CollectionSpec, words []string, limit int, readMany func(context.Context, *bqb.Query) ([]store.Record, error)) ([]store.Record, error)
	Write          func(ctx context.Context, name, key string, fn func(*sql.Tx) error) error
	Read           func(ctx context.Context, fn func(DBTX) error) error
}

// Columns returns the SELECT / RETURNING column list for records,
// optionally prefixed by a table alias (e.g. "r.").
func (d CollectionDialect) Columns(p string) string {
	return p + "key, " + p + "state, " + d.ValueRead(p) + ", " + p + "revision, " + p + "holder, " +
		p + "lease_until, " + p + "attempts, " + p + "created_at, " + p + "updated_at"
}

// collectionRegistry remembers registered specs, so a repeated Collection
// call with the same spec skips the DDL.
type collectionRegistry struct {
	mu   sync.Mutex
	done map[string]string // name -> spec fingerprint
}

// Collection registers spec and returns its handle (#579). Registration is idempotent.
func (s *Core) Collection(ctx context.Context, spec store.CollectionSpec) (store.Collection, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	fp := fmt.Sprintf("%v", spec)
	s.reg.mu.Lock()
	defer s.reg.mu.Unlock()
	if s.reg.done[spec.Name] != fp {
		err := s.engine.Write(ctx, func(tx *sql.Tx) error {
			if err := s.engine.Collections.Register(ctx, tx, spec); err != nil {
				return fmt.Errorf("register collection %s: %w", spec.Name, err)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if s.reg.done == nil {
			s.reg.done = map[string]string{}
		}
		s.reg.done[spec.Name] = fp
	}
	return &collection{core: s, spec: spec}, nil
}

type collection struct {
	core *Core
	spec store.CollectionSpec
}

var _ store.Collection = (*collection)(nil)

func (c *collection) d() *CollectionDialect { return &c.core.engine.Collections }

func (c *collection) render(q *bqb.Query) (string, []any, error) {
	return c.core.engine.Render(q)
}

func (c *collection) write(ctx context.Context, key string, fn func(tx *sql.Tx) error) error {
	if c.d().Write != nil {
		return c.d().Write(ctx, c.spec.Name, key, fn)
	}
	return c.core.engine.Write(ctx, fn)
}

func (c *collection) read(ctx context.Context, fn func(db DBTX) error) error {
	if c.d().Read != nil {
		return c.d().Read(ctx, fn)
	}
	return fn(c.core.engine.Reader)
}

func (c *collection) scan(r RowScanner) (store.Record, error) {
	var (
		rec                     store.Record
		value                   string
		lease, created, updated int64
	)
	if err := r.Scan(&rec.Key, &rec.State, &value, &rec.Revision, &rec.Holder, &lease, &rec.Attempts, &created, &updated); err != nil {
		return store.Record{}, err
	}
	rec.Collection = c.spec.Name
	rec.Value = json.RawMessage(value)
	rec.LeaseUntil, rec.CreatedAt, rec.UpdatedAt = FromNS(lease), FromNS(created), FromNS(updated)
	return rec, nil
}

func (c *collection) one(ctx context.Context, db DBTX, q *bqb.Query) (store.Record, error) {
	text, args, err := c.render(q)
	if err != nil {
		return store.Record{}, err
	}
	return c.scan(db.QueryRowContext(ctx, text, args...))
}

func (c *collection) many(ctx context.Context, db DBTX, q *bqb.Query) ([]store.Record, error) {
	text, args, err := c.render(q)
	if err != nil {
		return nil, err
	}
	return scanMany(ctx, db, text, c.scan, args...)
}

func (c *collection) exec(ctx context.Context, db DBTX, q *bqb.Query) (int64, error) {
	text, args, err := c.render(q)
	if err != nil {
		return 0, err
	}
	return execRows(ctx, db, text, args...)
}

func (c *collection) notFound(err error, key string) error {
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s %s", domain.ErrNotFound, c.spec.Name, key)
	}
	return err
}

func (c *collection) where(f store.RecordFilter, p string) (*bqb.Query, error) {
	w := c.d().CollectionCond(p, c.spec.Name)
	if len(f.Keys) > 0 {
		w.And(p+"key IN (?)", f.Keys)
	}
	if len(f.States) > 0 {
		w.And(p+"state IN (?)", f.States)
	}
	for _, n := range slices.Sorted(maps.Keys(f.Where)) {
		fld, unique, ok := c.spec.Lookup(n)
		if !ok {
			return nil, fmt.Errorf("%w: collection %s: field %q is not declared", domain.ErrInvalid, c.spec.Name, n)
		}
		expr := c.d().FieldExpr(fld.Path)
		w.And(expr+" = ?", f.Where[n])
		if unique {
			// The unique index is partial on non-empty values; repeat
			// its condition so the planner can use it.
			w.And(expr + " != ''")
		}
	}
	if !f.Since.IsZero() {
		w.And(p+"created_at >= ?", NS(f.Since))
	}
	if !f.Until.IsZero() {
		w.And(p+"created_at < ?", NS(f.Until))
	}
	if !f.UpdatedBefore.IsZero() {
		w.And(p+"updated_at < ?", NS(f.UpdatedBefore))
	}
	return w, nil
}

func (c *collection) listQuery(f store.RecordFilter) (*bqb.Query, error) {
	w, err := c.where(f, "")
	if err != nil {
		return nil, err
	}
	ord, err := store.RecordOrder(f.Order)
	if err != nil {
		return nil, err
	}
	lim := f.Limit
	if lim <= 0 {
		lim = store.DefaultLimit
	}
	return bqb.New("SELECT "+c.d().Columns("")+" FROM records WHERE ? ORDER BY "+ord+" LIMIT ?", w, lim), nil
}

func (c *collection) countQuery(f store.RecordFilter) (string, []any, error) {
	w, err := c.where(f, "")
	if err != nil {
		return "", nil, err
	}
	return c.render(bqb.New("SELECT state, COUNT(*) FROM records WHERE ? GROUP BY state", w))
}

func (c *collection) get(key string) *bqb.Query {
	return bqb.New("SELECT "+c.d().Columns("")+" FROM records WHERE ? AND key = ?",
		c.d().CollectionCond("", c.spec.Name), key)
}

func (c *collection) Put(ctx context.Context, r store.Record) (rec store.Record, created bool, err error) {
	defer slow(ctx, "put", c.spec.Name, time.Now(), &err)
	if r.Key == "" {
		return rec, false, fmt.Errorf("%w: %s: record needs a key", domain.ErrInvalid, c.spec.Name)
	}
	if r.Value, err = c.spec.CheckValue(r.Value); err != nil {
		return rec, false, err
	}
	err = c.write(ctx, r.Key, func(tx *sql.Tx) error {
		now := c.core.Now()
		at := r.CreatedAt
		if at.IsZero() {
			at = now
		}
		n, err := c.exec(ctx, tx, bqb.New("INSERT INTO records (collection, key, state, value, revision, holder, lease_until, attempts, created_at, updated_at)"+
			" VALUES (?, ?, ?, "+c.d().ValueBind+", 1, '', 0, 0, ?, ?) ON CONFLICT DO NOTHING",
			c.spec.Name, r.Key, r.State, string(r.Value), NS(at), NS(now)))
		if err != nil {
			return c.core.Classify(err, c.spec.Name+" "+r.Key)
		}
		if created = n == 1; created && c.d().AfterWrite != nil {
			if err := c.d().AfterWrite(ctx, tx, c.spec, r.Key); err != nil {
				return err
			}
		}
		rec, err = c.one(ctx, tx, c.get(r.Key))
		if created || !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		// Not inserted and no such key: a unique field holds it.
		return c.existingUnique(ctx, tx, r, &rec)
	})
	return rec, created, err
}

// existingUnique finds the record whose unique field value r repeats.
func (c *collection) existingUnique(ctx context.Context, tx *sql.Tx, r store.Record, out *store.Record) error {
	for _, f := range c.spec.Unique {
		v, ok := store.FieldText(r.Value, f.Path)
		if !ok || v == "" {
			continue
		}
		expr := c.d().FieldExpr(f.Path)
		rec, err := c.one(ctx, tx, bqb.New("SELECT "+c.d().Columns("")+" FROM records WHERE ? AND "+
			expr+" = ? AND "+expr+" != '' LIMIT 1", c.d().CollectionCond("", c.spec.Name), v))
		if err == nil {
			*out = rec
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return fmt.Errorf("%w: %s %s: insert ignored but no conflicting record found", domain.ErrConflict, c.spec.Name, r.Key)
}

func (c *collection) Get(ctx context.Context, key string) (rec store.Record, err error) {
	defer slow(ctx, "get", c.spec.Name, time.Now(), &err)
	err = c.read(ctx, func(db DBTX) error {
		var err error
		rec, err = c.one(ctx, db, c.get(key))
		return err
	})
	return rec, c.notFound(err, key)
}

func (c *collection) Update(ctx context.Context, r store.Record) (rec store.Record, err error) {
	defer slow(ctx, "update", c.spec.Name, time.Now(), &err)
	if r.Key == "" {
		return rec, fmt.Errorf("%w: %s: record needs a key", domain.ErrInvalid, c.spec.Name)
	}
	if r.Value, err = c.spec.CheckValue(r.Value); err != nil {
		return rec, err
	}
	err = c.write(ctx, r.Key, func(tx *sql.Tx) error {
		now := c.core.Now()
		q := bqb.New("UPDATE records SET state = ?, value = "+c.d().ValueBind+", revision = revision + 1, updated_at = ?",
			r.State, string(r.Value), NS(now))
		if r.LeaseUntil.IsZero() {
			q.Space(", holder = '', lease_until = 0")
		}
		q.Space("WHERE ? AND key = ? AND revision = ?", c.d().CollectionCond("", c.spec.Name), r.Key, r.Revision)
		if r.Holder == "" {
			q.Space("AND (holder = '' OR lease_until <= ?)", NS(now))
		} else {
			q.Space("AND holder = ? AND lease_until > ?", r.Holder, NS(now))
		}
		q.Space("RETURNING " + c.d().Columns(""))
		rec, err = c.one(ctx, tx, q)
		if errors.Is(err, sql.ErrNoRows) {
			return c.whyNot(ctx, tx, r, now)
		}
		if err != nil {
			return c.core.Classify(err, c.spec.Name+" "+r.Key)
		}
		if c.d().AfterWrite != nil {
			return c.d().AfterWrite(ctx, tx, c.spec, r.Key)
		}
		return nil
	})
	return rec, err
}

// whyNot explains an Update that matched no row.
func (c *collection) whyNot(ctx context.Context, tx *sql.Tx, r store.Record, now time.Time) error {
	cur, err := c.one(ctx, tx, c.get(r.Key))
	if err != nil {
		return c.notFound(err, r.Key)
	}
	live := cur.Holder != "" && cur.LeaseUntil.After(now)
	switch {
	case r.Holder != "" && (!live || cur.Holder != r.Holder):
		return fmt.Errorf("%w: %s %s is not leased to %s", domain.ErrNotHolder, c.spec.Name, r.Key, r.Holder)
	case r.Holder == "" && live:
		return fmt.Errorf("%w: %s %s is leased to %s", domain.ErrNotHolder, c.spec.Name, r.Key, cur.Holder)
	}
	return fmt.Errorf("%w: %s %s at revision %d, not %d", domain.ErrConflict, c.spec.Name, r.Key, cur.Revision, r.Revision)
}

func (c *collection) List(ctx context.Context, f store.RecordFilter) (out []store.Record, err error) {
	defer slow(ctx, "list", c.spec.Name, time.Now(), &err)
	q, err := c.listQuery(f)
	if err != nil {
		return nil, err
	}
	err = c.read(ctx, func(db DBTX) error {
		var err error
		out, err = c.many(ctx, db, q)
		return err
	})
	return out, err
}

func (c *collection) Count(ctx context.Context, f store.RecordFilter) (out map[string]int, err error) {
	defer slow(ctx, "count", c.spec.Name, time.Now(), &err)
	text, args, err := c.countQuery(f)
	if err != nil {
		return nil, err
	}
	err = c.read(ctx, func(db DBTX) error {
		m := map[string]int{}
		if err := eachQuery(ctx, db, text, func(r *sql.Rows) error {
			var (
				st string
				n  int
			)
			if err := r.Scan(&st, &n); err != nil {
				return err
			}
			m[st] = n
			return nil
		}, args...); err != nil {
			return err
		}
		out = m
		return nil
	})
	return out, err
}

func (c *collection) Claim(ctx context.Context, f store.RecordFilter, holder string, lease time.Duration) (rec store.Record, err error) {
	defer slow(ctx, "claim", c.spec.Name, time.Now(), &err)
	if f.Empty() || holder == "" || lease <= 0 {
		return rec, fmt.Errorf("%w: %s: claim needs a filter, a holder and a lease", domain.ErrInvalid, c.spec.Name)
	}
	err = c.write(ctx, "", func(tx *sql.Tx) error {
		for range claimTries {
			now := c.core.Now()
			key, err := c.candidate(ctx, tx, f, now)
			if err != nil {
				return c.notFound(err, "claimable record")
			}
			rec, err = c.one(ctx, tx, bqb.New("UPDATE records SET holder = ?, lease_until = ?, attempts = attempts + 1, revision = revision + 1, updated_at = ?"+
				" WHERE ? AND key = ? AND (holder = '' OR lease_until <= ?) RETURNING "+c.d().Columns(""),
				holder, NS(now.Add(lease)), NS(now), c.d().CollectionCond("", c.spec.Name), key, NS(now)))
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			return err
		}
		return fmt.Errorf("%w: %s: claim lost every race", domain.ErrConflict, c.spec.Name)
	})
	return rec, err
}

// claimQuery is the statement that finds Claim's candidate for f, which
// names at most one state, so records_state_created gives the order and
// holds only that state's rows (JOB-191).
func (c *collection) claimQuery(f store.RecordFilter, now time.Time) (string, []any, error) {
	w, err := c.where(f, "")
	if err != nil {
		return "", nil, err
	}
	return c.render(bqb.New("SELECT key, created_at FROM records WHERE ? AND (holder = '' OR lease_until <= ?) ORDER BY created_at, key LIMIT 1", w, NS(now)))
}

// claimFilters splits f into one filter per state it names, or f itself
// when it names none.
func claimFilters(f store.RecordFilter) []store.RecordFilter {
	if len(f.States) <= 1 {
		return []store.RecordFilter{f}
	}
	out := make([]store.RecordFilter, len(f.States))
	for i, st := range f.States {
		out[i] = f
		out[i].States = []string{st}
	}
	return out
}

// candidate returns the key of the oldest claimable record matching f:
// the best of one query per state.
func (c *collection) candidate(ctx context.Context, tx *sql.Tx, f store.RecordFilter, now time.Time) (string, error) {
	var (
		best    string
		bestAt  int64
		matched bool
	)
	for _, g := range claimFilters(f) {
		text, args, err := c.claimQuery(g, now)
		if err != nil {
			return "", err
		}
		var (
			key string
			at  int64
		)
		if err := tx.QueryRowContext(ctx, text, args...).Scan(&key, &at); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			return "", err
		}
		if !matched || at < bestAt || (at == bestAt && key < best) {
			best, bestAt, matched = key, at, true
		}
	}
	if !matched {
		return "", sql.ErrNoRows
	}
	return best, nil
}

func (c *collection) Renew(ctx context.Context, key, holder string, lease time.Duration) (rec store.Record, err error) {
	defer slow(ctx, "renew", c.spec.Name, time.Now(), &err)
	if holder == "" || lease <= 0 {
		return rec, fmt.Errorf("%w: %s: renew needs a holder and a lease", domain.ErrInvalid, c.spec.Name)
	}
	err = c.write(ctx, key, func(tx *sql.Tx) error {
		now := c.core.Now()
		rec, err = c.one(ctx, tx, bqb.New("UPDATE records SET lease_until = ? WHERE ?"+
			" AND key = ? AND holder = ? AND holder != '' AND lease_until > ? RETURNING "+c.d().Columns(""),
			NS(now.Add(lease)), c.d().CollectionCond("", c.spec.Name), key, holder, NS(now)))
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if _, err := c.one(ctx, tx, c.get(key)); err != nil {
			return c.notFound(err, key)
		}
		return fmt.Errorf("%w: %s %s is not leased to %s", domain.ErrNotHolder, c.spec.Name, key, holder)
	})
	return rec, err
}

func (c *collection) Delete(ctx context.Context, f store.RecordFilter) (n int, err error) {
	defer slow(ctx, "delete", c.spec.Name, time.Now(), &err)
	if f.Empty() {
		return 0, fmt.Errorf("%w: %s: delete needs a filter", domain.ErrInvalid, c.spec.Name)
	}
	w, err := c.where(f, "")
	if err != nil {
		return 0, err
	}
	err = c.write(ctx, "", func(tx *sql.Tx) error {
		if c.d().BeforeDelete != nil {
			if err := c.d().BeforeDelete(ctx, tx, c.spec, w); err != nil {
				return err
			}
		}
		m, err := c.exec(ctx, tx, bqb.New("DELETE FROM records WHERE ?", w))
		n = int(m)
		return err
	})
	return n, err
}

func (c *collection) Search(ctx context.Context, query string, limit int) (out []store.Record, err error) {
	defer slow(ctx, "search", c.spec.Name, time.Now(), &err)
	if len(c.spec.Search) == 0 {
		return nil, fmt.Errorf("%w: collection %s has no search fields", domain.ErrInvalid, c.spec.Name)
	}
	words := strings.Fields(query)
	if len(words) == 0 {
		return nil, fmt.Errorf("%w: empty search query", domain.ErrInvalid)
	}
	if limit <= 0 {
		limit = defaultSearchLimit
	}
	readMany := func(ctx context.Context, q *bqb.Query) ([]store.Record, error) {
		var out []store.Record
		err := c.read(ctx, func(db DBTX) error {
			var err error
			out, err = c.many(ctx, db, q)
			return err
		})
		return out, err
	}
	return c.d().Search(ctx, c.spec, words, limit, readMany)
}

// CollectionListSQL renders col's List statement for plan tests.
func CollectionListSQL(col store.Collection, f store.RecordFilter) (string, []any, error) {
	c := col.(*collection)
	q, err := c.listQuery(f)
	if err != nil {
		return "", nil, err
	}
	return c.render(q)
}

// CollectionCountSQL renders col's Count statement for plan tests.
func CollectionCountSQL(col store.Collection, f store.RecordFilter) (string, []any, error) {
	return col.(*collection).countQuery(f)
}

// CollectionClaimSQL renders col's Claim candidate statements for plan tests.
func CollectionClaimSQL(col store.Collection, f store.RecordFilter, now time.Time) ([]string, [][]any, error) {
	c := col.(*collection)
	var texts []string
	var args [][]any
	for _, g := range claimFilters(f) {
		q, a, err := c.claimQuery(g, now)
		if err != nil {
			return nil, nil, err
		}
		texts, args = append(texts, q), append(args, a)
	}
	return texts, args, nil
}
