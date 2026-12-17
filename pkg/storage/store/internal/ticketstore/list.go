package ticketstore

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// defaultRecallLimit bounds Recall when no limit is given.
const defaultRecallLimit = 10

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

// IsOpenPair reports whether ss is the open + in_progress status pair.
func IsOpenPair(ss []string) bool {
	return len(ss) == 2 && ((ss[0] == "open" && ss[1] == "in_progress") || (ss[0] == "in_progress" && ss[1] == "open"))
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

// BaseListWhere builds the shared WHERE clause prefix (text search, scalar
// equalities, holder/parent lists, kinds) for both SQL backends. When
// holderHint is true, a non-empty f.Holder also emits "t.holder <> ”" for
// SQLite's partial tickets_holder index (#1293).
func BaseListWhere(w *bqb.Query, f store.Filter, terms, ks []string, holderHint bool) {
	for _, term := range terms {
		w.And(`(LOWER(t.id) LIKE ? ESCAPE '!' OR LOWER(t.title) LIKE ? ESCAPE '!'
 OR LOWER(t.body) LIKE ? ESCAPE '!' OR LOWER(CAST(t.fields AS TEXT)) LIKE ? ESCAPE '!'
 OR LOWER(CAST(t.meta AS TEXT)) LIKE ? ESCAPE '!')`, term, term, term, term, term)
	}
	eq := func(col, v string) {
		if v != "" {
			w.And("t."+col+" = ?", v)
		}
	}
	eq("project", f.Project)
	if len(f.Projects) > 0 {
		w.And("t.project IN (?)", f.Projects)
	}
	eq("pool", f.Pool)
	if holderHint && f.Holder != "" {
		// tickets_holder is a partial index (holder <> ''). SQLite cannot
		// tell from a bound value that it holds, so without the literal
		// term it walked the priority index for a holder with no tickets,
		// 12ms a session on selfdev (#1293).
		w.And("t.holder <> ''")
	}
	eq("holder", f.Holder)
	if len(f.Holders) > 0 {
		w.And("t.holder <> '' AND t.holder IN (?)", f.Holders)
	}
	eq("parent_id", f.ParentID)
	if len(f.ParentIDs) > 0 {
		w.And("t.parent_id IN (?)", f.ParentIDs)
	}
	eq("created_by", f.CreatedBy)
	eq("f_key", f.Key)
	eq("f_workflow", f.Workflow)
	eq("f_state", f.State)
	if len(ks) > 0 {
		w.And("t.kind IN (?)", ks)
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

// AddRepoFilter narrows w to tickets whose meta.github.repo is repo, or is
// none of notIn (JOB-207). Case is ignored, as GitHub ignores it. useExists
// selects EXISTS/NOT EXISTS (Postgres) vs uncorrelated IN/NOT IN (SQLite, JOB-191).
func AddRepoFilter(w *bqb.Query, repo string, notIn []string, useExists bool) {
	inOp, notOp, sub := "t.id IN (", "t.id NOT IN (",
		"SELECT m.ticket_id FROM ticket_meta m WHERE m.pack = 'github' AND m.mkey = 'repo' AND LOWER(m.value) "
	if useExists {
		inOp, notOp, sub = "EXISTS (", "NOT EXISTS (",
			"SELECT 1 FROM ticket_meta m WHERE m.ticket_id = t.id AND m.pack = 'github' AND m.mkey = 'repo' AND LOWER(m.value) "
	}
	if repo != "" {
		w.And(inOp+sub+"= LOWER(?))", repo)
	}
	if len(notIn) > 0 {
		low := make([]string, len(notIn))
		for i, r := range notIn {
			low[i] = strings.ToLower(r)
		}
		w.And(notOp+sub+"IN (?))", low)
	}
}

// AddTailFilters appends the LinearIssue and Ready predicates shared by both engines.
func AddTailFilters(w *bqb.Query, f store.Filter, now int64) {
	if f.LinearIssue != "" {
		// Read the issue of each candidate by the ticket_meta primary key.
		// Starting from all Linear metadata would scan closed run history.
		w.And("UPPER((SELECT m.value FROM ticket_meta m WHERE m.ticket_id = t.id AND m.pack = 'linear' AND m.mkey = 'issue')) = UPPER(?)", f.LinearIssue)
	}
	if f.Ready {
		w.And("t.status = 'open'")
		w.And("t.defer_until <= ?", now)
		w.And(NotWaiting)
		w.And(NotBlocked)
		w.And(SlotsFree)
		w.And(ProviderReady)
	}
}

// SelectList builds the final SELECT ... FROM <from> ? ORDER BY <by> [LIMIT] query.
func SelectList(from string, w *bqb.Query, by string, limit int) *bqb.Query {
	q := bqb.New("SELECT "+TicketCols+" FROM "+from+" ?", w)
	q.Space("ORDER BY " + by)
	if limit >= 0 {
		// CAST keeps the statement text the same for every limit: a bare
		// bound LIMIT makes SQLite re-prepare a cached statement (#433).
		q.Space("LIMIT CAST(? AS BIGINT)", Limit(limit))
	}
	return q
}

// CandidateQuery builds ClaimNext's candidate statement: the holder's
// in-progress work, then tickets pre-assigned to it, then the pool queue.
// Dialects pass their holder predicate, repo filter form, and any trailing
// lock clause (Postgres FOR UPDATE OF t SKIP LOCKED).
func CandidateQuery(req store.ClaimNext, now int64, holderCond *bqb.Query, useExists bool, suffix string) *bqb.Query {
	w := bqb.New("t.project = ?", req.Project)
	w.And("t.kind IN (?)", FilterKinds(store.Filter{Kinds: req.Kinds, Ready: true}))
	queue := bqb.New("t.status = 'open' AND t.holder = '' AND t.pool = ?", req.Pool)
	AddRepoFilter(queue, req.Repo, req.RepoNotIn, useExists)
	w.And("(? OR (?))", holderCond, queue)
	w.And("t.defer_until <= ?", now)
	w.And(NotWaiting)
	w.And(NotBlocked)
	w.And(SlotsFree)
	w.And("(t.status = 'in_progress' OR " + ProviderReady + ")")
	return bqb.New("SELECT "+TicketCols+" FROM tickets t WHERE ? ORDER BY "+
		"CASE WHEN t.status = 'in_progress' THEN 0 WHEN t.holder <> '' THEN 1 ELSE 2 END, "+
		"t.priority, t.created_at, t.id LIMIT 1"+suffix, w)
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
	return eachQuery(ctx, s.engine.Reader, text, fn, args...)
}

func (s *Core) queryTickets(ctx context.Context, db DBTX, q *bqb.Query) ([]ticketRow, error) {
	text, args, err := s.engine.Render(q)
	if err != nil {
		return nil, err
	}
	return scanMany(ctx, db, text, scanTicket, args...)
}

// List returns tickets matching f in f.Order.
func (s *Core) List(ctx context.Context, f store.Filter) (out []domain.Ticket, err error) {
	defer slow(ctx, "list", "", time.Now(), &err)
	q, err := s.engine.ListQuery(f, NS(s.Now()))
	if err != nil {
		return nil, err
	}
	rows, err := s.queryTickets(ctx, s.engine.Reader, q)
	if err != nil {
		return nil, err
	}
	return s.withLabels(ctx, s.engine.Reader, toTickets(rows))
}

func (s *Core) candidateID(ctx context.Context, tx *sql.Tx, req store.ClaimNext) (string, error) {
	rows, err := s.queryTickets(ctx, s.bind(tx), s.engine.CandidateQuery(req, NS(s.Now())))
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "", sql.ErrNoRows
	}
	return rows[0].ID, nil
}

// ClosedSessions lists every closed session ticket's id and whether its
// fields name an ended state. The first scan_sessions after a start
// listed the whole tickets for this, labels query included (#1361).
func (s *Core) ClosedSessions(ctx context.Context) (out []store.ClosedSession, err error) {
	defer slow(ctx, "closed_sessions", "", time.Now(), &err)
	out = []store.ClosedSession{}
	err = s.Each(ctx, bqb.New("SELECT id, "+s.engine.EndedExpr+" FROM tickets "+
		"WHERE kind = ? AND status = ? ORDER BY id", string(domain.KindSession), string(domain.StatusClosed)),
		func(r *sql.Rows) error {
			var c store.ClosedSession
			if err := r.Scan(&c.ID, &c.Ended); err != nil {
				return err
			}
			out = append(out, c)
			return nil
		})
	return out, err
}

// Recall searches ticket comments: all words, then any word
// (Backend.RecallMatch), returning the first that has hits.
func (s *Core) Recall(ctx context.Context, rq store.RecallQuery) (out []store.RecallHit, err error) {
	defer slow(ctx, "recall", "", time.Now(), &err)
	words := strings.Fields(rq.Text)
	if len(words) == 0 {
		return nil, fmt.Errorf("%w: empty recall query", domain.ErrInvalid)
	}
	lim := rq.Limit
	if lim <= 0 {
		lim = defaultRecallLimit
	}
	read := s.engine.RecallRead
	if read == nil {
		read = func(_ context.Context, fn func(DBTX) error) error { return fn(s.engine.Reader) }
	}
	for _, match := range s.engine.RecallMatch(words) {
		var hits []store.RecallHit
		err = read(ctx, func(db DBTX) error {
			var err error
			hits, err = scanMany(ctx, db, s.engine.RecallSQL, func(r RowScanner) (store.RecallHit, error) {
				var h store.RecallHit
				var at int64
				if err := r.Scan(&h.Kind, &h.Ref, &h.TicketID, &h.Project, &at, &h.Snippet, &h.Score); err != nil {
					return h, err
				}
				h.At = FromNS(at)
				return h, nil
			}, match, rq.Project, rq.TicketID, int64(lim))
			return err
		})
		if err != nil || len(hits) > 0 {
			return hits, err
		}
	}
	return []store.RecallHit{}, nil
}

// CountRuns counts the distinct runs that own a step created in r,
// in pools (any pool when empty). The memory-edit gate asks this every
// time it is polled, and listing the steps to count their parents read
// thousands of rows (JOB-191).
func (s *Core) CountRuns(ctx context.Context, pools []string, r store.TimeRange) (n int, err error) {
	defer slow(ctx, "count_runs", "", time.Now(), &err)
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
