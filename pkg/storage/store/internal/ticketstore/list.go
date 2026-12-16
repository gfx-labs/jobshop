package ticketstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// TicketCols are the ticket table columns selected by List and ClaimNext.
const TicketCols = "t.id, t.project, t.kind, t.title, t.body, t.status, t.resolution, t.priority, t.pool, " +
	"t.holder, t.lease_until, t.fence, t.parent_id, t.defer_until, t.ephemeral, t.fields, t.meta, " +
	"t.revision, t.created_by, t.created_at, t.updated_at, t.closed_at, t.f_key, t.f_to, t.f_state, " +
	"t.f_workflow, t.f_index, t.f_waiting"

// Readiness SQL fragments over tickets aliased t, shared by List and ClaimNext.
const (
	// NotBlocked requires every blocks/waits_for target to be closed (and for
	// steps, closed done or skipped) (#90, #385).
	NotBlocked = `NOT EXISTS (
    SELECT 1 FROM edges e JOIN tickets b ON b.id = e.to_id
    WHERE e.from_id = t.id AND e.kind IN ('blocks','waits_for')
      AND (b.status <> 'closed' OR (b.kind = 'step' AND b.resolution NOT IN ('done','skipped'))))`
	// SlotsFree requires every resource t needs to have a free slot (#400).
	// Occupancy is in-progress tickets naming the same key; a key "name:..."
	// takes the cap of "name"; a key with no cap is unlimited. h.id <> t.id
	// leaves out a holder's own in-progress ticket.
	SlotsFree = `NOT EXISTS (
    SELECT 1 FROM ticket_resources r
    JOIN resource_caps c ON c.name = r.rkey OR c.name = r.rname
    WHERE r.ticket_id = t.id AND c.capacity <= (
      SELECT count(*) FROM ticket_resources hr JOIN tickets h ON h.id = hr.ticket_id
      WHERE h.status = 'in_progress' AND h.id <> t.id AND hr.rkey = r.rkey))`
	// ProviderReady requires a ready slot for each provider resource (#407).
	ProviderReady = `NOT EXISTS (
    SELECT 1 FROM ticket_resources r
    JOIN resource_providers p ON p.name = r.rkey
    WHERE r.ticket_id = t.id
      AND NOT EXISTS (SELECT 1 FROM resource_slots s WHERE s.pool = p.name AND s.state = 'ready'))`
	// NotWaiting excludes tickets parked on fields.wait (#381).
	NotWaiting = "t.f_waiting = 0"
)

func strs[T ~string](xs []T) []string {
	out := make([]string, len(xs))
	for i, x := range xs {
		out[i] = string(x)
	}
	return out
}

// FilterKinds is f.Kinds plus f.Kind; Ready with none means the claimable kinds.
func FilterKinds(f store.Filter) []string {
	ks := strs(f.Kinds)
	if f.Kind != "" {
		ks = append(ks, string(f.Kind))
	}
	if len(ks) == 0 && f.Ready {
		ks = strs(domain.ClaimableKinds)
	}
	return ks
}

// FilterStatuses is f.Statuses plus f.Status.
func FilterStatuses(f store.Filter) []string {
	ss := strs(f.Statuses)
	if f.Status != "" {
		ss = append(ss, string(f.Status))
	}
	return ss
}

// MetaMatches combines f.MetaPack/Key/Value with f.Meta and enforces MaxMetaFilters.
func MetaMatches(f store.Filter) ([]store.MetaMatch, error) {
	metas := f.Meta
	if f.MetaPack != "" && f.MetaKey != "" {
		metas = append([]store.MetaMatch{{Pack: f.MetaPack, Key: f.MetaKey, Value: f.MetaValue}}, metas...)
	}
	if len(metas) > store.MaxMetaFilters {
		return nil, fmt.Errorf("%w: at most %d meta filters", domain.ErrInvalid, store.MaxMetaFilters)
	}
	return metas, nil
}

// AddTextTerms appends case-insensitive LIKE predicates for each term.
func AddTextTerms(w *bqb.Query, terms []string) {
	for _, term := range terms {
		w.And(`(LOWER(t.id) LIKE ? ESCAPE '!' OR LOWER(t.title) LIKE ? ESCAPE '!'
 OR LOWER(t.body) LIKE ? ESCAPE '!' OR LOWER(CAST(t.fields AS TEXT)) LIKE ? ESCAPE '!'
 OR LOWER(CAST(t.meta AS TEXT)) LIKE ? ESCAPE '!')`, term, term, term, term, term)
	}
}

// AddRangeFilters appends the engine-independent holder/pool/time filters.
func AddRangeFilters(w *bqb.Query, f store.Filter) {
	if f.Unheld {
		w.And("t.holder = ''")
	}
	if len(f.PoolNotIn) > 0 {
		w.And("(t.pool = '' OR t.pool NOT IN (?))", f.PoolNotIn)
	}
	if !f.Since.IsZero() {
		w.And("t.updated_at >= ?", NS(f.Since))
	}
	if !f.KeepClosedSince.IsZero() {
		w.And("(t.status <> 'closed' OR t.closed_at >= ?)", NS(f.KeepClosedSince))
	}
	if f.Created != nil {
		if !f.Created.Since.IsZero() {
			w.And("t.created_at >= ?", NS(f.Created.Since))
		}
		if !f.Created.Until.IsZero() {
			w.And("t.created_at < ?", NS(f.Created.Until))
		}
	}
}

// AddReadyFilter appends the readiness predicates for List(Filter{Ready: true}).
func AddReadyFilter(w *bqb.Query, now int64) {
	w.And("t.status = 'open'")
	w.And("t.defer_until <= ?", now)
	w.And(NotWaiting)
	w.And(NotBlocked)
	w.And(SlotsFree)
	w.And(ProviderReady)
}

// OrderClause appends any After cursor predicate to w and returns the ORDER BY expression.
func OrderClause(w *bqb.Query, order store.Order, after string, metaOrdered bool) (string, error) {
	switch order {
	case "", store.OrderPriority:
		if after != "" {
			w.And(`EXISTS (SELECT 1 FROM tickets a WHERE a.id = ?
      AND (t.priority > a.priority OR (t.priority = a.priority AND (t.created_at > a.created_at
        OR (t.created_at = a.created_at AND t.id > a.id)))))`, after)
		}
		return "t.priority, t.created_at, t.id", nil
	case store.OrderNewest:
		if after != "" {
			w.And(`EXISTS (SELECT 1 FROM tickets a WHERE a.id = ?
      AND (t.created_at < a.created_at OR (t.created_at = a.created_at AND t.id < a.id)))`, after)
		}
		if metaOrdered {
			return "m0.created_at DESC, m0.ticket_id DESC", nil
		}
		return "t.created_at DESC, t.id DESC", nil
	case store.OrderOldest:
		if after != "" {
			w.And(`EXISTS (SELECT 1 FROM tickets a WHERE a.id = ?
      AND (t.created_at > a.created_at OR (t.created_at = a.created_at AND t.id > a.id)))`, after)
		}
		if metaOrdered {
			return "m0.created_at, m0.ticket_id", nil
		}
		return "t.created_at, t.id", nil
	case store.OrderIndex:
		if after != "" {
			return "", fmt.Errorf("%w: order %q has no cursor", domain.ErrInvalid, order)
		}
		return "t.f_index, t.created_at, t.id", nil
	default:
		return "", fmt.Errorf("%w: order %q", domain.ErrInvalid, order)
	}
}

// Each executes a bqb query against the read pool and calls fn for each row.
func (s *Core) Each(ctx context.Context, q *bqb.Query, fn func(*sql.Rows) error) error {
	text, args, err := s.engine.Render(q)
	if err != nil {
		return err
	}
	rows, err := s.engine.Reader.QueryContext(ctx, text, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *Core) queryTickets(ctx context.Context, db DBTX, q *bqb.Query) ([]ticketRow, error) {
	text, args, err := s.engine.Render(q)
	if err != nil {
		return nil, err
	}
	return scanMany(ctx, db, text, func(r *sql.Rows) (ticketRow, error) {
		return scanTicket(r)
	}, args...)
}

// ListQuery runs an engine-built List query on the reader and hydrates labels.
func (s *Core) ListQuery(ctx context.Context, q *bqb.Query) ([]domain.Ticket, error) {
	rows, err := s.queryTickets(ctx, s.engine.Reader, q)
	if err != nil {
		return nil, err
	}
	return s.withLabels(ctx, s.engine.Reader, toTickets(rows))
}

// CandidateID runs an engine-built ClaimNext candidate query in tx and
// returns the winning ticket id, or sql.ErrNoRows if none matched.
func (s *Core) CandidateID(ctx context.Context, tx *sql.Tx, q *bqb.Query) (string, error) {
	rows, err := s.queryTickets(ctx, s.bind(tx), q)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", sql.ErrNoRows
	}
	return rows[0].ID, nil
}

// CountRuns counts the distinct runs that own a step created in r,
// in pools (any pool when empty). The memory-edit gate asks this every
// time it is polled, and listing the steps to count their parents read
// thousands of rows (JOB-191).
func (s *Core) CountRuns(ctx context.Context, pools []string, r store.TimeRange) (int, error) {
	w := bqb.New("kind = ?", string(domain.KindStep))
	w.And("parent_id <> ''")
	if !r.Since.IsZero() {
		w.And("created_at >= ?", NS(r.Since))
	}
	if !r.Until.IsZero() {
		w.And("created_at < ?", NS(r.Until))
	}
	if len(pools) > 0 {
		w.And("pool IN (?)", pools)
	}
	text, args, err := s.engine.Render(bqb.New("SELECT COUNT(DISTINCT parent_id) FROM tickets WHERE ?", w))
	if err != nil {
		return 0, err
	}
	var n int
	err = s.engine.Reader.QueryRowContext(ctx, text, args...).Scan(&n)
	return n, err
}

// NS converts t to unix nanoseconds (0 for zero time).
func NS(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

// FromNS converts unix nanoseconds to UTC time (zero for 0).
func FromNS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.Unix(0, v).UTC()
}
