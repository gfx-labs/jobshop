package postgres

import (
	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/internal/ticketstore"
)

// Postgres ticket reads (#579 step 3): List uses EXISTS subqueries and
// ClaimNext locks its candidate with FOR UPDATE OF t SKIP LOCKED (JOB-41).
// Every value is bound; only fixed SQL text is concatenated.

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
	w := bqb.Optional("WHERE")
	ticketstore.BaseListWhere(w, f, terms, ticketstore.FilterKinds(f), false)
	ss := ticketstore.FilterStatuses(f)
	switch {
	case ticketstore.IsOpenPair(ss):
		// The same set, written as the partial indexes on open work
		// (tickets_run_key) are.
		w.And("t.status <> 'closed'")
	case len(ss) > 0:
		w.And("t.status IN (?)", ss)
	}
	ticketstore.AddRangeFilters(w, f)
	if f.Label != "" {
		w.And("EXISTS (SELECT 1 FROM labels l WHERE l.ticket_id = t.id AND l.label = ?)", f.Label)
	}
	for _, m := range metas {
		w.And("EXISTS (SELECT 1 FROM ticket_meta m WHERE m.ticket_id = t.id AND m.pack = ? AND m.mkey = ? AND m.value = ?)",
			m.Pack, m.Key, m.Value)
	}
	ticketstore.AddRepoFilter(w, f.Repo, f.RepoNotIn, true)
	ticketstore.AddTailFilters(w, f, now)
	by, err := ticketstore.OrderClause(w, f.Order, f.After, false)
	if err != nil {
		return nil, err
	}
	return ticketstore.SelectList("tickets t", w, by, f.Limit), nil
}

// candidateQuery picks ClaimNext's ticket with FOR UPDATE SKIP LOCKED
// (JOB-41), so concurrent claimers take different tickets instead of racing
// for the first one and retrying on a serialization failure.
func candidateQuery(req store.ClaimNext, now int64) *bqb.Query {
	holder := bqb.New("(t.status = 'in_progress' AND t.holder = ?) OR (t.status = 'open' AND t.holder = ?)", req.Holder, req.Holder)
	return ticketstore.CandidateQuery(req, now, holder, true, " FOR UPDATE OF t SKIP LOCKED")
}
