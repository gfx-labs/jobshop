package postgres

import (
	"context"
	"database/sql"
	"strings"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/domain"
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
	ticketstore.AddTextTerms(w, terms)
	eq := func(col, v string) {
		if v != "" {
			w.And("t."+col+" = ?", v)
		}
	}
	eq("project", f.Project)
	eq("pool", f.Pool)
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
	if ks := ticketstore.FilterKinds(f); len(ks) > 0 {
		w.And("t.kind IN (?)", ks)
	}
	ss := ticketstore.FilterStatuses(f)
	switch {
	case len(ss) == 2 && ((ss[0] == "open" && ss[1] == "in_progress") || (ss[0] == "in_progress" && ss[1] == "open")):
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
	repoFilter(w, f.Repo, f.RepoNotIn)
	if f.LinearIssue != "" {
		w.And("UPPER((SELECT m.value FROM ticket_meta m WHERE m.ticket_id = t.id AND m.pack = 'linear' AND m.mkey = 'issue')) = UPPER(?)", f.LinearIssue)
	}
	if f.Ready {
		ticketstore.AddReadyFilter(w, now)
	}
	by, err := ticketstore.OrderClause(w, f.Order, f.After, false)
	if err != nil {
		return nil, err
	}
	q := bqb.New("SELECT "+ticketstore.TicketCols+" FROM tickets t ?", w)
	q.Space("ORDER BY " + by)
	if f.Limit >= 0 {
		q.Space("LIMIT CAST(? AS BIGINT)", ticketstore.Limit(f.Limit))
	}
	return q, nil
}

// candidateQuery picks ClaimNext's ticket: the holder's in-progress
// work, then tickets pre-assigned to it, then the pool queue. It uses
// List's readiness fragments; the holder's own in-progress ticket
// already holds its provider slots. FOR UPDATE SKIP LOCKED (JOB-41)
// locks the row it returns and passes over rows another claimer has
// locked, so concurrent claimers take different tickets instead of
// racing for the first one and retrying on a serialization failure.
func candidateQuery(req store.ClaimNext, now int64) *bqb.Query {
	w := bqb.New("t.project = ?", req.Project)
	w.And("t.kind IN (?)", ticketstore.FilterKinds(store.Filter{Kinds: req.Kinds, Ready: true}))
	queue := bqb.New("t.status = 'open' AND t.holder = '' AND t.pool = ?", req.Pool)
	repoFilter(queue, req.Repo, req.RepoNotIn)
	w.And(`(
    (t.status = 'in_progress' AND t.holder = ?)
    OR (t.status = 'open' AND t.holder = ?)
    OR (?))`, req.Holder, req.Holder, queue)
	w.And("t.defer_until <= ?", now)
	w.And(ticketstore.NotWaiting)
	w.And(ticketstore.NotBlocked)
	w.And(ticketstore.SlotsFree)
	w.And("(t.status = 'in_progress' OR " + ticketstore.ProviderReady + ")")
	return bqb.New("SELECT "+ticketstore.TicketCols+" FROM tickets t WHERE ? ORDER BY "+
		"CASE WHEN t.status = 'in_progress' THEN 0 WHEN t.holder <> '' THEN 1 ELSE 2 END, "+
		"t.priority, t.created_at, t.id LIMIT 1 FOR UPDATE OF t SKIP LOCKED", w)
}

// repoFilter narrows w to tickets whose meta.github.repo is repo, or is
// none of notIn (JOB-207). Case is ignored, as GitHub ignores it.
func repoFilter(w *bqb.Query, repo string, notIn []string) {
	const sub = "SELECT 1 FROM ticket_meta m WHERE m.ticket_id = t.id AND m.pack = 'github' AND m.mkey = 'repo' AND LOWER(m.value) "
	if repo != "" {
		w.And("EXISTS ("+sub+"= LOWER(?))", repo)
	}
	if len(notIn) > 0 {
		low := make([]string, len(notIn))
		for i, r := range notIn {
			low[i] = strings.ToLower(r)
		}
		w.And("NOT EXISTS ("+sub+"IN (?))", low)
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
