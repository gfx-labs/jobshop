package sqlite

import (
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
	ks := ticketstore.FilterKinds(f)
	w := bqb.Optional("WHERE")
	ticketstore.BaseListWhere(w, f, terms, ks, true)
	if f.State != "" && len(ks) == 1 && ks[0] == string(domain.KindRun) {
		// tickets_run_state is a partial index (kind = 'run'). A bound
		// kind does not prove that, so a run list by state scanned
		// every run and sorted them: 1.5ms for no row on a copy of
		// selfdev, twice per scan trigger per tick (#1412).
		w.And("t.kind = 'run'")
	}
	ss := ticketstore.FilterStatuses(f)
	// Open work is a few tickets: a meta filter on it starts from them
	// (openMeta). Otherwise a newest or oldest list starts from the
	// meta index, which holds created_at (metaOrdered).
	openMeta := len(metas) > 0 && len(ks) > 0 && onlyOpen(ss)
	metaOrdered := len(metas) > 0 && !openMeta && (f.Order == store.OrderNewest || f.Order == store.OrderOldest)
	switch {
	case openMeta, f.LinearIssue != "" && len(ss) > 0:
		// tickets_kind(kind, status) needs the equality form; the
		// <> 'closed' form below made SQLite scan tickets.
		w.And("t.status IN (?)", ss)
	case ticketstore.IsOpenPair(ss):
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
	ticketstore.AddRepoFilter(w, f.Repo, f.RepoNotIn, false)
	ticketstore.AddTailFilters(w, f, now)
	by, err := ticketstore.OrderClause(w, f.Order, f.After, metaOrdered)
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
		f.Order == store.OrderNewest && !metaOrdered && f.Limit > 0 && f.Limit <= 50 {
		// The escalation sweep reads the latest 50 closed labelled tickets
		// every tick. Sort only the keys, then fetch wide fields and bodies
		// for the small bounded result. Keep broad and unbounded lists on
		// the single pass, and keep using the ordered index for meta lists.
		recent := bqb.New("SELECT t.id, t.created_at FROM tickets t ? ORDER BY "+by+
			" LIMIT CAST(? AS BIGINT)", w, ticketstore.Limit(f.Limit))
		return bqb.New("WITH recent AS MATERIALIZED (?) SELECT "+ticketstore.TicketCols+
			" FROM recent r CROSS JOIN tickets t ON t.id = r.id ORDER BY r.created_at DESC, r.id DESC", recent), nil
	}
	return ticketstore.SelectList(from, w, by, f.Limit), nil
}

// candidateQuery picks ClaimNext's ticket. ClaimNext validates that Holder is
// nonempty; spelling it out lets SQLite use the partial tickets_holder index
// for this OR branch and tickets_queue for the other.
func candidateQuery(req store.ClaimNext, now int64) *bqb.Query {
	holder := bqb.New("(t.status IN ('in_progress', 'open') AND t.holder <> '' AND t.holder = ?)", req.Holder)
	return ticketstore.CandidateQuery(req, now, holder, false, "")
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
