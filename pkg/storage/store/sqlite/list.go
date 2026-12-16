package sqlite

import (
	"context"
	"database/sql"
	"strings"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
)

// SQLite ticket reads (#579 step 3): List and ClaimNext build their WHERE
// clauses with SQLite-specific planner hints (partial indexes #1293, #1325,
// #1412; uncorrelated IN lists JOB-191; CROSS JOIN ticket_meta_newest #1314;
// MATERIALIZED recent-closed CTE). Every value is bound; only fixed SQL text
// is concatenated.

// listQuery builds the List statement for f at now (ns).
func listQuery(f store.Filter, now int64) (*bqb.Query, error) {
	terms, err := store.QueryTerms(f.Query)
	if err != nil {
		return nil, err
	}
	metas, err := ticketstore.MetaMatches(f)
	if err != nil {
		return nil, err
	}
	order := f.Order
	w := bqb.Optional("WHERE")
	ticketstore.AddTextTerms(w, terms)
	eq := func(col, v string) {
		if v != "" {
			w.And("t."+col+" = ?", v)
		}
	}
	eq("project", f.Project)
	eq("pool", f.Pool)
	if f.Holder != "" {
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
	ks := ticketstore.FilterKinds(f)
	if len(ks) > 0 {
		w.And("t.kind IN (?)", ks)
		if f.State != "" && len(ks) == 1 && ks[0] == string(domain.KindRun) {
			// tickets_run_state is a partial index (kind = 'run'). A bound
			// kind does not prove that, so a run list by state scanned
			// every run and sorted them: 1.5ms for no row on a copy of
			// selfdev, twice per scan trigger per tick (#1412).
			w.And("t.kind = 'run'")
		}
	}
	ss := ticketstore.FilterStatuses(f)
	// Open work is a few tickets: a meta filter on it starts from them
	// (openMeta). Otherwise a newest or oldest list starts from the
	// meta index, which holds created_at (metaOrdered).
	openMeta := len(metas) > 0 && len(ks) > 0 && onlyOpen(ss)
	metaOrdered := len(metas) > 0 && !openMeta && (order == store.OrderNewest || order == store.OrderOldest)
	switch {
	case openMeta, f.LinearIssue != "" && len(ss) > 0:
		// tickets_kind(kind, status) needs the equality form; the
		// <> 'closed' form below made SQLite scan tickets.
		w.And("t.status IN (?)", ss)
	case len(ss) == 2 && ((ss[0] == "open" && ss[1] == "in_progress") || (ss[0] == "in_progress" && ss[1] == "open")):
		// The same set, written as the partial indexes on open work
		// (tickets_run_key) are, so SQLite can use them.
		w.And("t.status <> 'closed'")
	case len(ss) == 1 && ss[0] == string(domain.StatusInProgress):
		// tickets_lease is a partial index on in-progress tickets. A
		// bound status does not prove that, so the supervisor's read of
		// every in-progress ticket scanned the whole table each tick: 16ms
		// warm, over a second on the first tick after a start (#1325).
		w.And("t.status = 'in_progress'")
	case len(ss) > 0:
		w.And("t.status IN (?)", ss)
	}
	ticketstore.AddRangeFilters(w, f)
	// Label and meta filters are uncorrelated IN lists, not EXISTS: with
	// statistics SQLite planned the EXISTS form for some values as a scan
	// of tickets that probed ticket_meta_lookup per row, 330ms for one
	// trigger's newest ticket on selfdev (JOB-191). The IN list is read
	// once through the lookup index.
	if f.Label != "" {
		if len(ss) == 1 && ss[0] == string(domain.StatusInProgress) {
			// tickets_lease indexes just in-progress tickets. Read their labels
			// by primary key rather than collecting every historical match.
			// Keep the comparison outside the scalar query to pin the lookup.
			w.And("(SELECT 1 FROM labels l WHERE l.ticket_id = t.id AND l.label = ?) = 1", f.Label)
		} else {
			w.And("t.id IN (SELECT l.ticket_id FROM labels l WHERE l.label = ?)", f.Label)
		}
	}
	for i, m := range metas {
		switch {
		case openMeta:
			// (ticket_id, pack, mkey) is unique. Keep the value comparison
			// outside the point lookup: SQLite can rewrite EXISTS to a
			// semi-join that starts from the value index and walks thousands
			// of historical matches for each open ticket.
			w.And("(SELECT m.value FROM ticket_meta m WHERE m.ticket_id = t.id AND m.pack = ? AND m.mkey = ?) = ?",
				m.Pack, m.Key, m.Value)
		case metaOrdered && i == 0:
			w.And("m0.pack = ? AND m0.mkey = ? AND m0.value = ?", m.Pack, m.Key, m.Value)
		default:
			w.And("t.id IN (SELECT m.ticket_id FROM ticket_meta m WHERE m.pack = ? AND m.mkey = ? AND m.value = ?)",
				m.Pack, m.Key, m.Value)
		}
	}
	repoFilter(w, f.Repo, f.RepoNotIn)
	if f.LinearIssue != "" {
		// Read the issue of each candidate by the ticket_meta primary key.
		// Starting from all Linear metadata would scan closed run history.
		w.And("UPPER((SELECT m.value FROM ticket_meta m WHERE m.ticket_id = t.id AND m.pack = 'linear' AND m.mkey = 'issue')) = UPPER(?)", f.LinearIssue)
	}
	if f.Ready {
		ticketstore.AddReadyFilter(w, now)
	}
	by, err := ticketstore.OrderClause(w, order, f.After, metaOrdered)
	if err != nil {
		return nil, err
	}
	from := "tickets t"
	if metaOrdered {
		// CROSS JOIN fixes the order: ticket_meta_newest yields the
		// candidates already sorted, the limit stops the walk early, and
		// no sort reads every candidate's ticket row (#1314).
		from = "ticket_meta m0 CROSS JOIN tickets t ON t.id = m0.ticket_id"
	}
	if f.Label != "" && len(ss) == 1 && ss[0] == string(domain.StatusClosed) &&
		order == store.OrderNewest && !metaOrdered && f.Limit > 0 && f.Limit <= 50 {
		// The escalation sweep reads the latest 50 closed labelled tickets
		// every tick. Sort only the keys, then fetch wide fields and bodies
		// for the small bounded result. Keep broad and unbounded lists on
		// the single pass, and keep using the ordered index for meta lists.
		recent := bqb.New("SELECT t.id, t.created_at FROM tickets t ? ORDER BY "+by+
			" LIMIT CAST(? AS BIGINT)", w, ticketstore.Limit(f.Limit))
		return bqb.New("WITH recent AS MATERIALIZED (?) SELECT "+ticketstore.TicketCols+
			" FROM recent r CROSS JOIN tickets t ON t.id = r.id ORDER BY r.created_at DESC, r.id DESC", recent), nil
	}
	q := bqb.New("SELECT "+ticketstore.TicketCols+" FROM "+from+" ?", w)
	q.Space("ORDER BY " + by)
	if f.Limit >= 0 {
		// CAST keeps the statement text the same for every limit: a bare
		// bound LIMIT makes SQLite re-prepare a cached statement (#433).
		q.Space("LIMIT CAST(? AS BIGINT)", ticketstore.Limit(f.Limit))
	}
	return q, nil
}

// candidateQuery picks ClaimNext's ticket: the holder's in-progress
// work, then tickets pre-assigned to it, then the pool queue. It uses
// List's readiness fragments; the holder's own in-progress ticket
// already holds its provider slots.
func candidateQuery(req store.ClaimNext, now int64) *bqb.Query {
	w := bqb.New("t.project = ?", req.Project)
	w.And("t.kind IN (?)", ticketstore.FilterKinds(store.Filter{Kinds: req.Kinds, Ready: true}))
	queue := bqb.New("t.status = 'open' AND t.holder = '' AND t.pool = ?", req.Pool)
	repoFilter(queue, req.Repo, req.RepoNotIn)
	// ClaimNext validates that Holder is nonempty. Spell it out so SQLite
	// can use the partial tickets_holder index for this OR branch and
	// tickets_queue for the other, not scan every ticket in the project.
	w.And(`(
    (t.status IN ('in_progress', 'open') AND t.holder <> '' AND t.holder = ?)
    OR (?))`, req.Holder, queue)
	w.And("t.defer_until <= ?", now)
	w.And(ticketstore.NotWaiting)
	w.And(ticketstore.NotBlocked)
	w.And(ticketstore.SlotsFree)
	w.And("(t.status = 'in_progress' OR " + ticketstore.ProviderReady + ")")
	return bqb.New("SELECT "+ticketstore.TicketCols+" FROM tickets t WHERE ? ORDER BY "+
		"CASE WHEN t.status = 'in_progress' THEN 0 WHEN t.holder <> '' THEN 1 ELSE 2 END, "+
		"t.priority, t.created_at, t.id LIMIT 1", w)
}

// repoFilter narrows w to tickets whose meta.github.repo is repo, or is
// none of notIn (JOB-207). Case is ignored, as GitHub ignores it.
func repoFilter(w *bqb.Query, repo string, notIn []string) {
	const sub = "SELECT m.ticket_id FROM ticket_meta m WHERE m.pack = 'github' AND m.mkey = 'repo' AND LOWER(m.value) "
	if repo != "" {
		w.And("t.id IN ("+sub+"= LOWER(?))", repo)
	}
	if len(notIn) > 0 {
		low := make([]string, len(notIn))
		for i, r := range notIn {
			low[i] = strings.ToLower(r)
		}
		w.And("t.id NOT IN ("+sub+"IN (?))", low)
	}
}

// List returns tickets matching f in f.Order.
func (s *Store) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	q, err := listQuery(f, ticketstore.NS(s.Now()))
	if err != nil {
		return nil, err
	}
	return s.ListQuery(ctx, q)
}

// claimCandidate reads ClaimNext's candidate in tx; sql.ErrNoRows means none.
func (s *Store) claimCandidate(ctx context.Context, tx *sql.Tx, req store.ClaimNext) (string, error) {
	return s.CandidateID(ctx, tx, candidateQuery(req, ticketstore.NS(s.Now())))
}

// onlyOpen reports whether ss names statuses and all of them are open work.
func onlyOpen(ss []string) bool {
	for _, s := range ss {
		if s != string(domain.StatusOpen) && s != string(domain.StatusInProgress) {
			return false
		}
	}
	return len(ss) > 0
}
